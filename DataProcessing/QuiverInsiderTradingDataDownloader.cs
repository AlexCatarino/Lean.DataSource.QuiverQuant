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
using System.Text.RegularExpressions;
using Newtonsoft.Json;
using QuantConnect.DataSource;
using QuantConnect.DataSource.QuiverQuant;
using QuantConnect.Logging;
using QuantConnect.Util;

namespace QuantConnect.DataProcessing
{
    /// <summary>
    /// QuiverInsiderTradingDataDownloader implementation. https://www.quiverquant.com/
    /// </summary>
    public class QuiverInsiderTradingDataDownloader : QuiverDataDownloader
    {
        public const string VendorDataName = "insidertrading";

        private readonly QuiverDeliveryQueue _queue;
        private int _fetched;

        /// <summary>
        /// The fewest days a run fetches back from its processing date, whatever the configuration: a run that is
        /// skipped or fails leaves its rows to a later run, which finds them only when its window reaches their day. Quiver
        /// has uploaded filings up to 23 days late.
        /// </summary>
        public const int MinimumLookbackDays = 30;

        // A ticker file's, without its day
        private const int RowColumns = 14;

        private static readonly List<char> _defunctDelimiters = new()
        {
            '-',
            '_',
            '+',
            '|',
            '='
        };

        /// <summary>
        /// Creates a new instance of <see cref="QuiverInsiderTrading"/>
        /// </summary>
        /// <param name="destinationFolder">The folder where the data will be saved</param>
        /// <param name="processedDataDirectory">The folder where the data will be read from</param>
        /// <param name="apiKey">The QuiverQuant API key</param>
        public QuiverInsiderTradingDataDownloader(string destinationFolder, string processedDataDirectory, string apiKey = null)
            : base(2, TimeSpan.FromSeconds(1), apiKey)
        {
            _queue = new QuiverDeliveryQueue(Path.Combine(destinationFolder, VendorName, VendorDataName),
                Path.Combine(processedDataDirectory, VendorName, VendorDataName),
                // The filing time
                row => row.Split(',')[0] is { Length: 14 } filed ? QuiverDeliveryQueue.ParseDate(filed[..8]) : null,
                // Quiver can send a trade without it: the columns tell an older layout
                isOldLayout: row => row.Split(',').Length != RowColumns);
        }

        public QuiverInsiderTradingDataDownloader()
            : base(2, TimeSpan.FromSeconds(1))
        {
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
        /// Fetches the window of a processing date and publishes the trades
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
                    Log.Error($"QuiverInsiderTradingDataDownloader.RunWindow(): Failed to download/process {VendorDataName} data for date: {date:yyyy-MM-dd}");
                    // The earlier days of the window were fetched by earlier runs too
                    fetched &= date != processingDate;
                }
            }
            return Flush(availableDate()) && fetched;
        }

        /// <summary>
        /// Fetches a single day of insider trading data and accumulates it per-ticker in memory.
        /// </summary>
        /// <param name="processDate">The date of data to be fetched</param>
        /// <returns>True if the day was fetched and parsed successfully</returns>
        public virtual bool Run(DateTime processDate)
        {
            var stopwatch = Stopwatch.StartNew();
            Log.Trace($"QuiverInsiderTradingDataDownloader.Run(): Start downloading QuiverQuant Insider Trading data for {processDate:yyyy-MM-dd}");

            var today = DateTime.UtcNow.Date;
            try
            {
                if (processDate > today || processDate == DateTime.MinValue)
                {
                    Log.Trace($"Encountered data from invalid date: {processDate:yyyy-MM-dd} - Skipping");
                    return false;
                }

                var quiverInsiderTradingData = HttpRequester($"live/insiders?date={processDate:yyyyMMdd}").SynchronouslyAwaitTaskResult();
                if (string.IsNullOrWhiteSpace(quiverInsiderTradingData))
                {
                    return false;
                }
                AddFetched(quiverInsiderTradingData, processDate);
            }
            catch (Exception e) when (e is not UnauthorizedAccessException)
            {
                Log.Error(e);
                return false;
            }

            Log.Trace($"QuiverInsiderTradingDataDownloader.Run(): Finished in {stopwatch.Elapsed.ToStringInvariant(null)}");
            return true;
        }

        /// <summary>
        /// Accumulates per ticker the trades of a live/insiders response.
        /// </summary>
        /// <param name="quiverInsiderTradingData">The response</param>
        /// <param name="processDate">The date it was fetched for</param>
        public void AddFetched(string quiverInsiderTradingData, DateTime processDate)
        {
            var insiderTradingByDate = JsonConvert.DeserializeObject<List<RawInsiderTrading>>(quiverInsiderTradingData, _jsonSerializerSettings);

            foreach (var insiderTrade in insiderTradingByDate)
            {
                var quiverTicker = insiderTrade.Ticker;
                if (quiverTicker == null) continue;

                if (insiderTrade.Uploaded == null)
                {
                    Log.Trace($"QuiverInsiderTradingDataDownloader.Run(): Skipping row with null Uploaded for ticker {quiverTicker} on {processDate:yyyyMMdd}");
                    continue;
                }

                if (!TryNormalizeDefunctTicker(quiverTicker, out var tickerList))
                {
                    Log.Error($"QuiverInsiderTradingDataDownloader.Run(): Defunct ticker {quiverTicker} is unable to be parsed. Continuing...");
                    continue;
                }

                // The row's first column is the day it becomes available, not the filing day, so the filing time is kept
                var fileDate = insiderTrade.FileDate == default
                    ? string.Empty
                    : insiderTrade.FileDate.ToString("yyyyMMddHHmmss", CultureInfo.InvariantCulture);
                var transactionDate = insiderTrade.Date == default
                    ? string.Empty
                    : insiderTrade.Date.ToString("yyyyMMdd", CultureInfo.InvariantCulture);
                var name = SanitizeCsv(insiderTrade.Name);
                var officerTitle = SanitizeCsv(insiderTrade.OfficerTitle);
                var transactionCode = insiderTrade.TransactionCode.ToCsv();
                var ownership = insiderTrade.DirectOrIndirectOwnership.ToCsv();
                var acquiredDisposed = insiderTrade.AcquiredDisposedCode.ToCsv();

                var line = $"{fileDate},{transactionDate}," +
                           $"{transactionCode},{insiderTrade.PricePerShare?.ToStringInvariant()},{insiderTrade.Shares?.ToStringInvariant()},{insiderTrade.SharesOwnedFollowing?.ToStringInvariant()}," +
                           $"{acquiredDisposed},{ownership},{name},{officerTitle}," +
                           $"{insiderTrade.IsDirector.ToCsv()},{insiderTrade.IsOfficer.ToCsv()},{insiderTrade.IsTenPercentOwner.ToCsv()},{insiderTrade.IsOther.ToCsv()}";

                foreach (var rawTicker in tickerList)
                {
                    var ticker = Regex.Replace(rawTicker, @"[^A-Z0-9.]", string.Empty).Trim('.');
                    if (!Regex.IsMatch(ticker, @"^[A-Z0-9][A-Z0-9.]*[A-Z0-9]$") && !Regex.IsMatch(ticker, @"^[A-Z0-9]$"))
                    {
                        Log.Trace($"QuiverInsiderTradingDataDownloader.Run(): Skipping invalid ticker '{rawTicker}' on {processDate:yyyyMMdd}");
                        continue;
                    }
                    // The ticker names the issuer as of the upload, not as of the day the row is delivered
                    _queue.Add(ticker, line, insiderTrade.Uploaded.Value.Date);
                    _fetched++;
                }
            }
        }

        /// <summary>
        /// Appends the fetched trades that no delivered ticker file holds yet, dated the day they become available, and
        /// adds to the universe the trades of mapped tickers that no delivered universe file holds yet. Trades a run
        /// cannot publish wait in the ledger for a later run.
        /// </summary>
        /// <param name="availableDate">The UTC day the rows become available: the day after the run</param>
        /// <returns>True on success</returns>
        public bool Flush(DateTime availableDate)
        {
            var published = _queue.Publish(availableDate, UniverseDate(availableDate), false, QuiverEquityMap.Load());
            if (_fetched == 0)
            {
                Log.Error($"QuiverInsiderTradingDataDownloader.Flush(): No data accumulated; treating run as a failure (likely unable to reach QuiverQuant).");
                return false;
            }
            return published;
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

        private static string SanitizeCsv(string value)
        {
            if (string.IsNullOrEmpty(value))
            {
                return string.Empty;
            }
            return value.Replace(",", string.Empty).Replace("\r", string.Empty).Replace("\n", string.Empty).Trim();
        }

        /// <summary>
        /// Tries to normalize a potentially defunct ticker into a normal ticker.
        /// </summary>
        /// <param name="rawTicker">Ticker as received from InsiderTrading</param>
        /// <param name="tickerList">an array the non-defunct ticker of the same company</param>
        /// <returns>true for success, false for failure</returns>
        protected static bool TryNormalizeDefunctTicker(string rawTicker, out string[] tickerList)
        {
            var ticker = rawTicker.Split(':').Last().Replace("\"", string.Empty).ToUpperInvariant().Trim();
            foreach (var delimChar in _defunctDelimiters)
            {
                var length = ticker.IndexOf(delimChar);

                // Continue until we exhaust all delimiters
                if (length == -1)
                {
                    continue;
                }

                tickerList = ticker.Substring(0, length).Trim().Split(' ');
                return true;
            }

            tickerList = ticker.Split(' ');
            return true;
        }

        private class RawInsiderTrading : QuiverInsiderTrading
        {
            [JsonProperty(PropertyName = "Ticker")]
            public string Ticker { get; set; } = null!;

            [JsonProperty(PropertyName = "uploaded")]
            public DateTime? Uploaded { get; set; }
        }

    }
}
