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
using Newtonsoft.Json;
using QuantConnect;
using QuantConnect.Configuration;
using QuantConnect.DataProcessing;
using QuantConnect.Logging;
using QuantConnect.Util;

/// <summary>
/// QuiverGovernmentContractDownloader implementation.
/// </summary>
public class QuiverGovernmentContractDownloader : QuiverDataDownloader
{
    public const string VendorDataName = "governmentcontracts";

    private readonly int _maximumPagesToFetch = Config.GetInt("quiver-max-pages", 100);
    private readonly string _processedDataDirectory;
    private readonly QuiverDeliveryQueue _queue;

    /// <summary>
    /// The fewest days a run fetches back from its processing date, whatever the configuration: a run that is
    /// skipped or fails leaves its contracts to a later run, which finds them only when its window reaches their date
    /// </summary>
    public const int MinimumLookbackDays = 7;

    /// <summary>
    /// Creates a new instance of <see cref="QuiverGovernmentContracts"/>
    /// </summary>
    /// <param name="destinationFolder">The folder where the data will be saved</param>
    /// <param name="processedDataDirectory">The folder where the delivered data is read from</param>
    /// <param name="apiKey">The QuiverQuant API key</param>
    public QuiverGovernmentContractDownloader(string destinationFolder, string processedDataDirectory, string apiKey = null)
        : base(Config.GetInt("rate-limit", 5), TimeSpan.FromSeconds(10), apiKey)
    {
        _jsonSerializerSettings.NullValueHandling = NullValueHandling.Ignore;
        _processedDataDirectory = Path.Combine(processedDataDirectory, VendorName, VendorDataName);
        _queue = new QuiverDeliveryQueue(Path.Combine(destinationFolder, VendorName, VendorDataName), _processedDataDirectory,
            // The action date
            row => QuiverDeliveryQueue.ParseDate(row.Split(',')[^1]));
    }

    /// <summary>
    /// Fetches the window of a processing date and publishes the contracts
    /// </summary>
    /// <param name="processingDate">The date the run is for</param>
    /// <param name="lookbackDays">The configured days to fetch before it</param>
    /// <param name="datasetStartDate">The first date Quiver has contracts for</param>
    /// <param name="today">The UTC date of the run: read once the window is fetched, so a run that crosses midnight
    /// publishes to files live has not read</param>
    /// <returns>False when the processing date could not be fetched or a file could not be written</returns>
    public bool RunWindow(DateTime processingDate, int lookbackDays, DateTime datasetStartDate, Func<DateTime> today)
    {
        var fetched = true;
        foreach (var date in FetchDates(processingDate, lookbackDays))
        {
            if (date >= datasetStartDate && !Run(date))
            {
                Log.Error($"QuiverGovernmentContractsDataDownloader.RunWindow(): Failed to download/process {VendorDataName} data for date: {date:yyyy-MM-dd}");
                // The earlier days of the window were fetched by earlier runs too
                fetched &= date != processingDate;
            }
        }
        return Flush(today()) && fetched;
    }

    /// <summary>
    /// The days a run fetches for a processing date
    /// </summary>
    /// <param name="processingDate">The last day to fetch</param>
    /// <param name="lookbackDays">The configured days to fetch before it</param>
    public static IEnumerable<DateTime> FetchDates(DateTime processingDate, int lookbackDays)
    {
        for (var date = processingDate.AddDays(-Math.Max(lookbackDays, MinimumLookbackDays)); date <= processingDate; date = date.AddDays(1))
        {
            yield return date;
        }
    }

    /// <summary>
    /// Fetches a day of government contracts and accumulates them per ticker in memory.
    /// </summary>
    /// <param name="processDate">The date of data to be fetched</param>
    /// <returns>True if every page of the day was fetched</returns>
    public virtual bool Run(DateTime processDate)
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
            // Both line breaks end a row for the readers
            var description = govContract.Description?.Replace(",", ";").Replace("\r", " ").Replace("\n", " ");
            var agency = govContract.Agency?.Replace(",", ";").Replace("\r", " ").Replace("\n", " ");
            var actionDate = govContract.ActionDate == DateTime.MinValue ? processDate : govContract.ActionDate;
            // The row's first column is the day it becomes available, so the action date is kept as the last one, and
            // names the company that won the contract
            _queue.Add(govContract.Ticker.ToUpperInvariant(), $"{description},{agency},{govContract.Amount.ToStringInvariant()},{actionDate:yyyyMMdd}", actionDate);
        }
    }

    /// <summary>
    /// Appends the fetched contracts that no delivered ticker file holds yet, available from the end of the run's
    /// day, and adds to the universe the contracts of mapped tickers that no delivered universe file holds yet.
    /// Contracts a run cannot publish wait in the ledger for a later run.
    /// </summary>
    /// <param name="today">The UTC date of the run</param>
    /// <returns>True on success</returns>
    public bool Flush(DateTime today)
    {
        var universeDate = UniverseDate(today);
        // Live reads the file of its current day, so today's file, once delivered, takes no more rows
        var universeRead = universeDate == today && File.Exists(Path.Combine(_processedDataDirectory, "universe", $"{today:yyyyMMdd}.csv"));
        return _queue.Publish(today.AddDays(1), universeDate, universeRead, QuiverEquityMap.Load());
    }

    /// <summary>
    /// The universe file a run on a day writes. A file is selected at the end of its day, and a universe selected
    /// on Saturday or Sunday is replaced by Monday's before the open, so Friday's and Saturday's runs write Sunday's.
    /// </summary>
    private static DateTime UniverseDate(DateTime today) => today.DayOfWeek switch
    {
        DayOfWeek.Friday => today.AddDays(2),
        DayOfWeek.Saturday => today.AddDays(1),
        _ => today
    };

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