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
using System.Text.RegularExpressions;
using Newtonsoft.Json;
using QuantConnect.DataSource;
using QuantConnect.DataSource.QuiverQuant;
using QuantConnect.Logging;
using QuantConnect.Util;

namespace QuantConnect.DataProcessing
{
    /// <summary>
    /// QuiverCNBCDataDownloader implementation.
    /// </summary>
    public class QuiverCNBCDataDownloader : QuiverDataDownloader
    {
        public const string VendorDataName = "cnbc";

        private readonly QuiverDeliveryQueue _queue;
        private int _fetched;

        /// <summary>
        /// The fewest days a run fetches back from its processing date, whatever the configuration: a run that is
        /// skipped or fails leaves its rows to a later run, which finds them only when its window reaches their day.
        /// Quiver uploads some advice late: 3.9% of 2026's more than 7 days after it aired, 0.1% more than 14
        /// </summary>
        public const int MinimumLookbackDays = 14;

        /// <summary>
        /// Creates a new instance of <see cref="QuiverCNBC"/>
        /// </summary>
        /// <param name="destinationFolder">The folder where the data will be saved</param>
        /// <param name="processedDataDirectory">The folder where the data will be read from</param>
        /// <param name="apiKey">The Vendor API key</param>
        public QuiverCNBCDataDownloader(string destinationFolder, string processedDataDirectory, string apiKey = null)
            : base(100, TimeSpan.FromSeconds(60), apiKey)
        {
            _queue = new QuiverDeliveryQueue(Path.Combine(destinationFolder, VendorName, VendorDataName),
                Path.Combine(processedDataDirectory, VendorName, VendorDataName),
                // The advice day
                row => QuiverDeliveryQueue.ParseDate(row.Split(',')[0]));
        }

        /// <summary>
        /// Fetches the window of a processing date and publishes the advice
        /// </summary>
        /// <param name="processingDate">The date the run is for</param>
        /// <param name="lookbackDays">The configured days to fetch before it</param>
        /// <param name="availableDate">The UTC day the new rows become available, the day after the run: read once
        /// the window is fetched, so a run that crosses midnight publishes to a file live has not read</param>
        /// <returns>False when the processing date could not be fetched or a file could not be written</returns>
        public bool RunWindow(DateTime processingDate, int lookbackDays, Func<DateTime> availableDate)
        {
            var fetched = true;
            foreach (var date in FetchDates(processingDate, lookbackDays))
            {
                if (!Run(date))
                {
                    Log.Error($"QuiverCNBCDataDownloader.RunWindow(): Failed to download/process {VendorDataName} data for date: {date:yyyy-MM-dd}");
                    // The earlier days of the window were fetched by earlier runs too
                    fetched &= date != processingDate;
                }
            }
            return Flush(availableDate()) && fetched;
        }

        /// <summary>
        /// A run of a history rebuild: publishes the saved responses' advice uploaded before the run, whatever its
        /// day. A daily run fetches only its window, which misses advice Quiver uploads later than that.
        /// </summary>
        /// <param name="responses">The live/cnbc responses saved after the history, by the advice day they are for</param>
        /// <param name="runTime">When the run happens: its advice becomes available the next UTC day</param>
        /// <returns>False when a file could not be written</returns>
        public bool RunHistory(IEnumerable<KeyValuePair<DateTime, string>> responses, DateTime runTime)
        {
            // A run fetches days before its own, whatever their upload time says
            foreach (var (adviceDate, response) in responses.Where(x => x.Key < runTime.Date))
            {
                AddFetched(response, adviceDate, runTime);
            }
            return Flush(runTime.Date.AddDays(1));
        }

        /// <summary>
        /// Runs the instance of the object with a given date.
        /// </summary>
        /// <param name="processDate">The date of data to be fetched and processed</param>
        /// <returns>True if process all downloads successfully</returns>
        public virtual bool Run(DateTime processDate)
        {
            var stopwatch = Stopwatch.StartNew();
            Log.Trace($"QuiverCNBCDataDownloader.Run(): Start downloading/processing QuiverQuant CNBC data");

            var today = DateTime.UtcNow.Date;
            try
            {
                if (processDate >= today || processDate == DateTime.MinValue)
                {
                    Log.Trace($"Encountered data from invalid date: {processDate:yyyy-MM-dd} - Skipping");
                    return false;
                }

                var quiverCnbcData = HttpRequester($"live/cnbc?date={processDate:yyyyMMdd}").SynchronouslyAwaitTaskResult();
                if (string.IsNullOrWhiteSpace(quiverCnbcData))
                {
                    // We've already logged inside HttpRequester
                    return false;
                }

                AddFetched(quiverCnbcData, processDate);
            }
            catch (Exception e) when (e is not UnauthorizedAccessException)
            {
                Log.Error(e);
                return false;
            }

            Log.Trace($"QuiverCNBCDataDownloader.Run(): Finished in {stopwatch.Elapsed.ToStringInvariant(null)}");
            return true;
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
        /// Accumulates per ticker the rows of a live/cnbc response.
        /// </summary>
        /// <param name="quiverCnbcData">The response</param>
        /// <param name="processDate">The date it was fetched for: the day of the advice</param>
        /// <param name="uploadedBefore">When the run is replayed for history, the time it ran: a response for a past
        /// day lists advice uploaded after it, which the run could not have fetched</param>
        public void AddFetched(string quiverCnbcData, DateTime processDate, DateTime? uploadedBefore = null)
        {
            var cnbcByDate = JsonConvert.DeserializeObject<List<RawCNBC>>(quiverCnbcData, _jsonSerializerSettings);

            foreach (var cnbc in cnbcByDate)
            {
                if (cnbc.UploadTime >= uploadedBefore)
                {
                    continue;
                }
                var ticker = cnbc.Ticker;
                if (ticker == null)
                {
                    Log.Error($"QuiverCNBCDataDownloader.Run(): Null value for Ticker on {processDate:yyyyMMdd}");
                    continue;
                }

                ticker = ticker.Split(':').Last().Replace("\"", string.Empty).ToUpperInvariant().Trim();
                // Strip characters not allowed in tickers (only letters, digits, and mid-string dots are valid)
                ticker = Regex.Replace(ticker, @"[^A-Z0-9.]", string.Empty);
                ticker = ticker.Trim('.');

                // Validate: must be non-empty, only letters/digits/dots, dot not at start or end
                if (!Regex.IsMatch(ticker, @"^[A-Z0-9][A-Z0-9.]*[A-Z0-9]$") && !Regex.IsMatch(ticker, @"^[A-Z0-9]$"))
                {
                    Log.Trace($"QuiverCNBCDataDownloader.Run(): Skipping invalid ticker '{ticker}' on {processDate:yyyyMMdd}");
                    continue;
                }

                var note = SanitizeCsv(cnbc.Notes);
                var traders = SanitizeCsv(cnbc.Traders);
                var curRow = $"{cnbc.Direction.ToCsv()},{traders},{note}";
                // The row's first column is the day it becomes available, not the advice day, so the advice day is kept
                // and names the company the ticker meant then
                _queue.Add(ticker, $"{processDate:yyyyMMdd},{curRow}", processDate);
                _fetched++;
            }
        }

        /// <summary>
        /// Appends the fetched advice that no delivered ticker file holds yet, dated the day it becomes available, and
        /// adds to the universe the advice of mapped tickers that no delivered universe file holds yet. Advice a run
        /// cannot publish waits in the ledger for a later run.
        /// </summary>
        /// <param name="availableDate">The UTC day the rows become available: the day after the run, since live
        /// reads a day's universe file from its start and drops rows added to a file it read</param>
        /// <returns>True on success</returns>
        public bool Flush(DateTime availableDate)
        {
            var published = _queue.Publish(availableDate, UniverseDate(availableDate), false, QuiverEquityMap.Load());
            if (_fetched == 0)
            {
                Log.Error($"QuiverCNBCDataDownloader.Flush(): No data accumulated; treating run as a failure (likely unable to reach QuiverQuant).");
                return false;
            }
            return published;
        }

        private static string SanitizeCsv(string value)
        {
            if (string.IsNullOrEmpty(value))
            {
                return string.Empty;
            }
            return value.Replace(",", string.Empty).Replace("\r", string.Empty).Replace("\n", string.Empty).Trim();
        }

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

        private class RawCNBC: QuiverCNBC
        {
            /// <summary>
            /// Date that the CNBC data was received
            /// </summary>
            [JsonProperty(PropertyName = "Date")]
            [JsonConverter(typeof(DateTimeJsonConverter), "yyyy-MM-dd")]
            public DateTime Date { get; set; }

            /// <summary>
            /// The ticker/symbol for the company
            /// </summary>
            [JsonProperty(PropertyName = "Ticker")]
            public string Ticker { get; set; }

            /// <summary>
            /// When Quiver published the advice
            /// </summary>
            [JsonProperty(PropertyName = "Upload_Time")]
            public DateTime? UploadTime { get; set; }
        }

    }
}
