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
using System.Globalization;
using System.IO;
using System.Linq;
using Newtonsoft.Json;
using QuantConnect.Data.Auxiliary;
using QuantConnect.DataSource;
using QuantConnect.Lean.Engine.DataFeeds;
using QuantConnect.Logging;
using QuantConnect.Util;

namespace QuantConnect.DataProcessing
{
    /// <summary>
    /// QuiverLobbyingDataDownloader implementation.
    /// </summary>
    public class QuiverLobbyingDataDownloader : QuiverDataDownloader
    {
        public const string VendorDataName = "lobbying";

        private readonly string _destinationFolder;
        private readonly string _universeFolder;
        private readonly string _processedDataDirectory;
        // The fetched rows of each ticker, without the column of the day they become available
        private readonly Dictionary<string, HashSet<string>> _lobbyingByTicker = [];
        // The rows this run adds, by ticker, as written to the ticker files
        private readonly Dictionary<string, List<string>> _added = [];

        /// <summary>
        /// Creates a new instance of <see cref="QuiverLobbying"/>
        /// </summary>
        /// <param name="destinationFolder">The folder where the data will be saved</param>
        /// <param name="processedDataDirectory">The folder where the data will be read from</param>
        /// <param name="apiKey">The Vendor API key</param>
        public QuiverLobbyingDataDownloader(string destinationFolder, string processedDataDirectory, string apiKey = null)
            : base(100, TimeSpan.FromSeconds(60), apiKey)
        {
            _destinationFolder = Path.Combine(destinationFolder, VendorName, VendorDataName);
            _universeFolder = Path.Combine(_destinationFolder, "universe");
            _processedDataDirectory = Path.Combine(processedDataDirectory, VendorName, VendorDataName);

            Directory.CreateDirectory(_universeFolder);
        }

        /// <summary>
        /// Runs the instance of the object.
        /// </summary>
        /// <param name="processDate">date of data to be processed</param>
        /// <returns>True if process all downloads successfully</returns>
        public bool Run(DateTime processDate)
        {
            var stopwatch = Stopwatch.StartNew();
            Log.Trace($"QuiverLobbyingDataDownloader.Run(): Start downloading/processing QuiverQuant Lobbying data");

            var today = DateTime.UtcNow.Date;
            try
            {
                if (processDate >= today || processDate == DateTime.MinValue)
                {
                    Log.Trace($"Encountered data from invalid date: {processDate:yyyy-MM-dd} - Skipping");
                    return false;
                }

                var quiverLobbyingData = HttpRequester($"live/lobbying?date_from={processDate.AddDays(-1):yyyyMMdd}&date_to={processDate:yyyyMMdd}").SynchronouslyAwaitTaskResult();
                if (string.IsNullOrWhiteSpace(quiverLobbyingData))
                {
                    // We've already logged inside HttpRequester
                    return false;
                }

                AddFetched(quiverLobbyingData);
            }
            catch (Exception e) when (e is not UnauthorizedAccessException)
            {
                Log.Error(e);
                return false;
            }

            Log.Trace($"QuiverLobbyingDataDownloader.Run(): Finished in {stopwatch.Elapsed.ToStringInvariant(null)}");
            return true;
        }

        /// <summary>
        /// Accumulates per ticker the records of a live/lobbying response.
        /// </summary>
        /// <param name="quiverLobbyingData">The response</param>
        public void AddFetched(string quiverLobbyingData)
        {
            foreach (var lobbying in JsonConvert.DeserializeObject<List<RawLobbying>>(quiverLobbyingData, _jsonSerializerSettings))
            {
                var ticker = lobbying.Ticker.ToUpperInvariant();
                if (!_lobbyingByTicker.TryGetValue(ticker, out var lines))
                {
                    _lobbyingByTicker[ticker] = lines = [];
                }

                var client = lobbying.Client?.Replace("\n", " ").Replace(",", " ").Trim();
                var issue = lobbying.Issue?.Replace("\n", " ").Replace(",", " ").Trim();
                var specificIssue = lobbying.SpecificIssue?.Replace("\n", " ").Replace(",", " ").Trim();
                // The row's first column is the day it becomes available, so Quiver's date is kept as the last one
                lines.Add($"{client},{issue},{specificIssue},{lobbying.Amount?.ToStringInvariant()},{lobbying.Date:yyyyMMdd}");
            }
        }

        /// <summary>
        /// Appends the fetched records that no ticker file holds yet, available from the start of the given day.
        /// </summary>
        /// <param name="availableDate">The UTC day the rows become available: the day after the run, since live
        /// reads a day's universe file from its start and drops rows added to a file it read</param>
        /// <returns>True on success</returns>
        public bool Flush(DateTime availableDate)
        {
            try
            {
                // A ticker row ends a day after its first column
                _lobbyingByTicker.DoForEach(kvp => SaveContentToFile(kvp.Key, kvp.Value, availableDate.AddDays(-1)));
            }
            catch (Exception e)
            {
                Log.Error(e);
                return false;
            }
            return true;
        }

        /// <summary>
        /// Writes the records this run added to the universe file of the day they become available. Earlier files
        /// are never rewritten: their rows reached live algorithms on their day.
        /// </summary>
        /// <param name="availableDate">The UTC day the rows become available, as given to <see cref="Flush"/></param>
        /// <returns>True if the universe file was written or there was nothing to add</returns>
        public bool ProcessUniverse(DateTime availableDate)
        {
            if (!_canCreateUniverseFiles)
            {
                Log.Trace("QuiverLobbyingDataDownloader.ProcessUniverse(): Map files not available, skipping universe generation");
                return false;
            }
            if (_added.Count == 0)
            {
                Log.Trace("QuiverLobbyingDataDownloader.ProcessUniverse(): No new rows");
                return true;
            }

            try
            {
                var mapFileProvider = new LocalZipMapFileProvider();
                mapFileProvider.Initialize(new DefaultDataProvider());

                var name = $"{availableDate:yyyyMMdd}.csv";
                // A second run on a day adds to the file the first one delivered; live has not read it yet
                var delivered = Path.Combine(_processedDataDirectory, "universe", name);
                HashSet<string> lines = File.Exists(delivered) ? [.. File.ReadAllLines(delivered).Where(x => !string.IsNullOrWhiteSpace(x))] : [];
                foreach (var (ticker, rows) in _added)
                {
                    var sid = SecurityIdentifier.GenerateEquity(ticker, Market.USA, true, mapFileProvider, availableDate);
                    foreach (var row in rows)
                    {
                        lines.Add($"{sid},{ticker}{row[row.IndexOf(',')..]}");
                    }
                }
                File.WriteAllLines(Path.Combine(_universeFolder, name), lines.OrderBy(x => x));
            }
            catch (Exception e)
            {
                Log.Error(e);
                return false;
            }
            return true;
        }

        /// <summary>
        /// Appends to a ticker's file the fetched records it does not hold yet; the rows it holds keep their day.
        /// </summary>
        /// <param name="name">File name (ticker)</param>
        /// <param name="contents">Fetched rows, without their first column</param>
        /// <param name="date">The first column of the new rows</param>
        private void SaveContentToFile(string name, IEnumerable<string> contents, DateTime date)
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
                .Select(x => $"{date:yyyyMMdd},{x}")
                .Where(x => !held.Contains(Identity(x)))
                .ToList();
            if (added.Count == 0)
            {
                return;
            }
            _added[ticker] = added;

            var finalLines = lines.Distinct().Concat(added)
                .OrderBy(x => DateTime.ParseExact(x.Split(',').First(), "yyyyMMdd", CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal))
                .ToList();
            File.WriteAllLines(finalPath, finalLines);
        }

        /// <summary>
        /// A record's row without the day it became available
        /// </summary>
        private static string Identity(string line) => line[(line.IndexOf(',') + 1)..];

        private class RawLobbying : QuiverLobbying
        {
            /// <summary>
            /// The date of the data being consolidated and received, parsed from the API's date-only format
            /// </summary>
            [JsonProperty(PropertyName = "Date")]
            [JsonConverter(typeof(DateTimeJsonConverter), "yyyy-MM-dd")]
            public new DateTime Date { get; set; }

            /// <summary>
            /// The ticker/symbol for the company
            /// </summary>
            [JsonProperty(PropertyName = "Ticker")]
            public string Ticker { get; set; }
        }

    }
}
