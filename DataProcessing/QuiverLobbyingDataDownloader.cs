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
using QuantConnect.DataSource;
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

        private readonly QuiverDeliveryQueue _queue;

        /// <summary>
        /// The fewest days a run fetches back from its processing date, whatever the configuration: a run that is
        /// skipped or fails leaves its rows to a later run, which finds them only when its window reaches their day
        /// </summary>
        public const int MinimumLookbackDays = 7;

        /// <summary>
        /// Creates a new instance of <see cref="QuiverLobbying"/>
        /// </summary>
        /// <param name="destinationFolder">The folder where the data will be saved</param>
        /// <param name="processedDataDirectory">The folder where the data will be read from</param>
        /// <param name="apiKey">The Vendor API key</param>
        public QuiverLobbyingDataDownloader(string destinationFolder, string processedDataDirectory, string apiKey = null)
            : base(100, TimeSpan.FromSeconds(60), apiKey)
        {
            _queue = new QuiverDeliveryQueue(Path.Combine(destinationFolder, VendorName, VendorDataName),
                Path.Combine(processedDataDirectory, VendorName, VendorDataName),
                // Quiver's date, the filing's
                row => QuiverDeliveryQueue.ParseDate(row.Split(',')[^1]));
        }

        /// <summary>
        /// Fetches the window of a processing date and publishes the records
        /// </summary>
        /// <param name="processingDate">The date the run is for</param>
        /// <param name="lookbackDays">The configured days to fetch before it</param>
        /// <param name="availableDate">The UTC day the rows become available: the day after the run</param>
        /// <returns>False when the processing date could not be fetched or a file could not be written</returns>
        public bool RunWindow(DateTime processingDate, int lookbackDays, Func<DateTime> availableDate)
        {
            var fetched = true;
            foreach (var date in FetchDates(processingDate, lookbackDays))
            {
                if (!Run(date))
                {
                    Log.Error($"QuiverLobbyingDataDownloader.RunWindow(): Failed to download/process {VendorDataName} data for date: {date:yyyy-MM-dd}");
                    // The earlier days of the window were fetched by earlier runs too
                    fetched &= date != processingDate;
                }
            }
            return Flush(availableDate()) && fetched;
        }

        /// <summary>
        /// The days a run fetches for a processing date, one request each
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
        /// Fetches the lobbying records of a date.
        /// </summary>
        /// <param name="processDate">The date to fetch</param>
        /// <returns>True if process all downloads successfully</returns>
        public virtual bool Run(DateTime processDate)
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

                // date_to is exclusive
                var quiverLobbyingData = HttpRequester($"live/lobbying?date_from={processDate:yyyyMMdd}&date_to={processDate.AddDays(1):yyyyMMdd}").SynchronouslyAwaitTaskResult();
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
                var client = Clean(lobbying.Client);
                var issue = Clean(lobbying.Issue);
                var specificIssue = Clean(lobbying.SpecificIssue);
                // The row's first column is the day it becomes available, so Quiver's date is kept as the last one
                _queue.Add(lobbying.Ticker.ToUpperInvariant(), $"{client},{issue},{specificIssue},{lobbying.Amount?.ToStringInvariant()},{lobbying.Date:yyyyMMdd}", lobbying.Date);
            }
        }

        /// <summary>
        /// Appends the fetched records that no delivered ticker file holds yet, and adds to the universe the records
        /// of mapped tickers that no delivered universe file holds yet. Records a run cannot publish wait in the
        /// ledger for a later run.
        /// </summary>
        /// <param name="availableDate">The UTC day the rows become available: the day after the run, since live
        /// reads a day's universe file from its start and drops rows added to a file it read</param>
        /// <returns>True on success</returns>
        public bool Flush(DateTime availableDate) =>
            // A ticker row ends a day after its first column
            _queue.Publish(availableDate.AddDays(-1), UniverseDate(availableDate), false, QuiverEquityMap.Load());

        /// <summary>
        /// The universe file of the rows available on a day. A universe read on Saturday or Sunday is replaced by
        /// Monday's before the open, so a weekend day's rows go to Monday's file.
        /// </summary>
        private static DateTime UniverseDate(DateTime availableDate) => availableDate.DayOfWeek switch
        {
            DayOfWeek.Saturday => availableDate.AddDays(2),
            DayOfWeek.Sunday => availableDate.AddDays(1),
            _ => availableDate
        };

        /// <summary>
        /// A text field on one row of one column
        /// </summary>
        private static string Clean(string text) => text?.Replace("\r", " ").Replace("\n", " ").Replace(",", " ").Trim();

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

            /// <summary>
            /// The specific issue, as the API names it
            /// </summary>
            [JsonProperty(PropertyName = "Specific_Issue")]
            public new string SpecificIssue { get; set; }
        }

    }
}
