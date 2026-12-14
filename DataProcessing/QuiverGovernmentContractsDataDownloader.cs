/*
 * QUANTCONNECT.COM - Democratizing Finance, Empowering Individuals.
 * Lean Algorithmic Trading Engine v2.0. Copyright 2014 QuantConnect Corporation.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
*/

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using Newtonsoft.Json;
using QuantConnect;
using QuantConnect.Configuration;
using QuantConnect.Data.Auxiliary;
using QuantConnect.DataProcessing;
using QuantConnect.Lean.Engine.DataFeeds;
using QuantConnect.Logging;
using QuantConnect.Util;

/// <summary>
/// QuiverGovernmentContractDownloader implementation.
/// </summary>
public class QuiverGovernmentContractDownloader : QuiverDataDownloader
{
    public const string VendorDataName = "governmentcontracts";

    private readonly int _maximumPagesToFetch = Config.GetInt("quiver-max-pages", 100);
    private readonly string _destinationFolder;
    private readonly string _processedDataDirectory;
    private readonly Func<string, DateTime, SecurityIdentifier> _generateEquity;
    // The fetched rows of each ticker, without the column of the day they become available
    private readonly Dictionary<string, HashSet<string>> _govContractsByTicker = [];
    // The rows this run adds, by ticker, as written to the ticker files
    private readonly Dictionary<string, List<string>> _added = [];

    /// <summary>
    /// Creates a new instance of <see cref="QuiverGovernmentContracts"/>
    /// </summary>
    public QuiverGovernmentContractDownloader()
        : base(Config.GetInt("rate-limit", 5), TimeSpan.FromSeconds(10))
    {
        _jsonSerializerSettings.NullValueHandling = NullValueHandling.Ignore;

        var outputDirectory = Config.Get("temp-output-directory", "/temp-output-directory");
        _destinationFolder = Path.Combine(outputDirectory, "alternative", VendorName, VendorDataName);
        Directory.CreateDirectory(_destinationFolder);
        _processedDataDirectory = Path.Combine(Globals.DataFolder, "alternative", VendorName, VendorDataName);
        try
        {
            Directory.CreateDirectory(_processedDataDirectory);
        }
        catch
        {
            // We might be running in an environment where we don't have access to create directories
            // so we do nothing with the exception
        }

        var mapFileProvider = new LocalZipMapFileProvider();
        mapFileProvider.Initialize(new DefaultDataProvider());
        _generateEquity = (ticker, mappingResolveDate) => SecurityIdentifier.GenerateEquity(ticker, Market.USA, true, mapFileProvider, mappingResolveDate);
    }

    /// <summary>
    /// Fetches a day of government contracts and accumulates them per ticker in memory.
    /// </summary>
    /// <param name="processDate">The date of data to be fetched</param>
    /// <returns>True if every page of the day was fetched</returns>
    public bool Run(DateTime processDate)
    {
        var stopwatch = Stopwatch.StartNew();
        Log.Trace($"QuiverGovernmentContractsDataDownloader.Run(): Start downloading/processing QuiverQuant GovernmentContracts data");

        try
        {
            var page = 0;
            while (page++ < _maximumPagesToFetch)
            {
                var quiverGovContractsData = HttpRequester($"live/govcontractsall?date={processDate:yyyyMMdd}&page={page}").SynchronouslyAwaitTaskResult();
                if (string.IsNullOrWhiteSpace(quiverGovContractsData) || quiverGovContractsData == "[]")
                {
                    break;
                }
                AddFetched(quiverGovContractsData, processDate);
            }

            if (_govContractsByTicker.Count == 0) return false;

            Log.Trace($@"QuiverGovernmentContractsDataDownloader.Run(): Received data on on {processDate:yyyy-MM-dd}: Last page: {page - 1}");

            if (page >= _maximumPagesToFetch)
            {
                Log.Trace($"QuiverGovernmentContractsDataDownloader.Run(): Reached maximum pages to fetch {_maximumPagesToFetch} for date {processDate:yyyy-MM-dd}. There may be more data available.");
                return false;
            }
        }
        catch (Exception e) when (e is not UnauthorizedAccessException)
        {
            Log.Error(e);
            return false;
        }

        Log.Trace($"QuiverGovernmentContractsDataDownloader.Run(): Finished in {stopwatch.Elapsed.ToStringInvariant(null)}");
        return true;
    }

    /// <summary>
    /// Accumulates per ticker the contracts of a live/govcontractsall page.
    /// </summary>
    /// <param name="quiverGovContractsData">The page</param>
    /// <param name="processDate">The date it was fetched for, the action date of contracts without one</param>
    public void AddFetched(string quiverGovContractsData, DateTime processDate)
    {
        foreach (var govContract in JsonConvert.DeserializeObject<List<RawGovernmentContract>>(quiverGovContractsData, _jsonSerializerSettings))
        {
            var ticker = govContract.Ticker.ToUpperInvariant();
            if (!_govContractsByTicker.TryGetValue(ticker, out var lines))
            {
                _govContractsByTicker[ticker] = lines = [];
            }

            var description = govContract.Description?.Replace(",", ";").Replace("\n", " ");
            var actionDate = govContract.ActionDate == DateTime.MinValue ? processDate : govContract.ActionDate;
            // The row's first column is the day it becomes available, so the action date is kept as the last one
            lines.Add($"{description},{govContract.Agency},{govContract.Amount.ToStringInvariant()},{actionDate:yyyyMMdd}");
        }
    }

    /// <summary>
    /// Appends the fetched contracts that no ticker file holds yet, available from the end of the day of their
    /// universe file.
    /// </summary>
    /// <param name="today">The UTC date of the run</param>
    /// <returns>True on success</returns>
    public bool Flush(DateTime today)
    {
        var availableDate = UniverseDate(today).AddDays(1);
        try
        {
            _govContractsByTicker.DoForEach(kvp => SaveContentToFile(kvp.Key, kvp.Value, availableDate));
        }
        catch (Exception e)
        {
            Log.Error(e);
            return false;
        }
        return true;
    }

    /// <summary>
    /// Writes the contracts this run added to one universe file. Earlier files are never rewritten: their rows
    /// reached live algorithms on their day.
    /// </summary>
    /// <param name="today">The UTC date of the run, as given to <see cref="Flush"/></param>
    /// <returns>True if the universe file was written or there was nothing to add</returns>
    public bool ProcessUniverse(DateTime today)
    {
        if (_added.Count == 0)
        {
            Log.Trace("QuiverGovernmentContractsDataDownloader.ProcessUniverse(): No new rows");
            return true;
        }

        var universeFolder = Path.Combine(_destinationFolder, "universe");
        Directory.CreateDirectory(universeFolder);

        var date = UniverseDate(today);
        var name = $"{date:yyyyMMdd}.csv";
        try
        {
            // A second run on a day adds to the file the first one delivered; live has not read it yet
            var delivered = Path.Combine(_processedDataDirectory, "universe", name);
            HashSet<string> lines = File.Exists(delivered) ? [.. File.ReadAllLines(delivered).Where(x => !string.IsNullOrWhiteSpace(x))] : [];
            foreach (var (ticker, rows) in _added)
            {
                var sid = _generateEquity(ticker, date);
                if (sid.Date.Year < 1998) continue;
                foreach (var row in rows)
                {
                    lines.Add($"{sid},{ticker}{row[row.IndexOf(',')..]}");
                }
            }
            File.WriteAllLines(Path.Combine(universeFolder, name), lines.OrderBy(x => x));
        }
        catch (Exception e)
        {
            Log.Error(e);
            return false;
        }
        return true;
    }

    /// <summary>
    /// The universe file a run writes: the run's own day, which live reads until its end, unless a run that day
    /// already delivered it and live may have read it; then the next day.
    /// </summary>
    private DateTime UniverseDate(DateTime today)
    {
        return File.Exists(Path.Combine(_processedDataDirectory, "universe", $"{today:yyyyMMdd}.csv")) ? today.AddDays(1) : today;
    }

    /// <summary>
    /// Appends to a ticker's file the fetched contracts it does not hold yet; the rows it holds keep their day.
    /// </summary>
    /// <param name="name">File name (ticker)</param>
    /// <param name="contents">Fetched rows, without the day they become available</param>
    /// <param name="availableDate">The day the new rows become available</param>
    private void SaveContentToFile(string name, IEnumerable<string> contents, DateTime availableDate)
    {
        var ticker = name.ToUpperInvariant();
        name = name.ToLowerInvariant();
        var finalPath = Path.Combine(_destinationFolder, $"{name}.csv");

        List<string> lines = [];
        foreach (var path in new[] { Path.Combine(_processedDataDirectory, $"{name}.csv"), finalPath })
        {
            if (File.Exists(path))
            {
                lines.AddRange(File.ReadAllLines(path).Where(x => !string.IsNullOrWhiteSpace(x)));
            }
        }
        var held = lines.Select(Identity).ToHashSet();

        var added = contents
            .Select(x => $"{availableDate:yyyyMMdd},{x}")
            .Where(x => !held.Contains(Identity(x)))
            .ToList();
        if (added.Count == 0)
        {
            return;
        }
        _added[ticker] = added;

        File.WriteAllLines(finalPath, lines.Distinct().Concat(added).OrderBy(x => Parse.DateTimeExact(x[..8], "yyyyMMdd")));
    }

    /// <summary>
    /// A contract's row without the day it became available. Earlier versions wrote the action date in its place.
    /// </summary>
    private static string Identity(string line)
    {
        var columns = line.Split(',');
        return columns.Length > 4
            ? string.Join(",", columns.Skip(1))
            : string.Join(",", columns.Skip(1).Append(columns[0]));
    }

    private class RawGovernmentContract
    {
        /// <summary>
        /// Date that the GovernmentContracts spend was reported
        /// </summary>
        [JsonProperty(PropertyName = "Date")]
        [JsonConverter(typeof(DateTimeJsonConverter), "yyyy-MM-dd")]
        public DateTime Date { get; set; }

        /// <summary>
        /// Date that the GovernmentContracts spend was reported
        /// </summary>
        [JsonProperty(PropertyName = "action_date")]
        [JsonConverter(typeof(DateTimeJsonConverter), "yyyy-MM-dd")]
        public DateTime ActionDate { get; set; }

        /// <summary>
        /// The ticker/symbol for the company
        /// </summary>
        [JsonProperty(PropertyName = "Ticker")]
        public string Ticker { get; set; }

        /// <summary>
        /// Contract description
        /// </summary>
        [JsonProperty(PropertyName = "Description")]
        public string Description { get; set; }

        /// <summary>
        /// Awarding Agency Name
        /// </summary>
        [JsonProperty(PropertyName = "Agency")]
        public string Agency { get; set; }

        /// <summary>
        /// Total dollars obligated under the given contract
        /// </summary>
        [JsonProperty(PropertyName = "Amount")]
        public decimal Amount { get; set; }
    }

}