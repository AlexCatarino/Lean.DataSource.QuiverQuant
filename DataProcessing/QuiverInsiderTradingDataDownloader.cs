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
using QuantConnect.Data.Auxiliary;
using QuantConnect.DataSource;
using QuantConnect.DataSource.QuiverQuant;
using QuantConnect.Lean.Engine.DataFeeds;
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

        private readonly string _destinationFolder;
        private readonly string _universeFolder;
        private readonly string _processedDataDirectory;
        // The fetched rows of each ticker, without the column of the day they become available
        private readonly Dictionary<string, HashSet<string>> _insiderTradingByTicker = [];
        // The rows this run adds, by ticker, as written to the ticker files
        private readonly List<string> _universeAdded = [];
        private DateTime _firstFetched = DateTime.MaxValue;

        /// <summary>
        /// The fewest days a run fetches back from its processing date, whatever the configuration: a run that is
        /// skipped or fails leaves its rows to a later run, which finds them only when its window reaches their day
        /// </summary>
        public const int MinimumLookbackDays = 7;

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
            _destinationFolder = Path.Combine(destinationFolder, VendorName, VendorDataName);
            _universeFolder = Path.Combine(_destinationFolder, "universe");
            _processedDataDirectory = Path.Combine(processedDataDirectory, VendorName, VendorDataName);

            Directory.CreateDirectory(_universeFolder);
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
        /// Fetches a single day of insider trading data and accumulates it per-ticker in memory.
        /// </summary>
        /// <param name="processDate">The date of data to be fetched</param>
        /// <returns>True if the day was fetched and parsed successfully</returns>
        public bool Run(DateTime processDate)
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
            if (processDate < _firstFetched)
            {
                _firstFetched = processDate;
            }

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
                    if (!_insiderTradingByTicker.TryGetValue(ticker, out var lines))
                    {
                        _insiderTradingByTicker[ticker] = lines = [];
                    }
                    lines.Add(line);
                }
            }
        }

        /// <summary>
        /// Appends the fetched rows that no delivered ticker file holds yet, dated the day they become available, and
        /// collects for the universe the rows of mapped tickers that no delivered universe file holds yet, so a row
        /// whose ticker maps after its ticker file got it still reaches the universe while it is in the window.
        /// </summary>
        /// <param name="availableDate">The UTC day the rows become available: the day after the run</param>
        /// <returns>True on success</returns>
        public bool Flush(DateTime availableDate)
        {
            if (_insiderTradingByTicker.Count == 0)
            {
                Log.Error($"QuiverInsiderTradingDataDownloader.Flush(): No data accumulated; treating run as a failure (likely unable to reach QuiverQuant).");
                return false;
            }
            if (!_canCreateUniverseFiles)
            {
                Log.Error("QuiverInsiderTradingDataDownloader.Flush(): Map files not available");
                return false;
            }
            // Only delivered rows count: a failed run's output is not published
            var delivered = _insiderTradingByTicker.Keys.ToDictionary(x => x, x => ReadDelivered(Path.Combine(_processedDataDirectory, $"{x.ToLowerInvariant()}.csv")));
            var universeDate = UniverseDate(availableDate);
            if (delivered.Values.Any(lines => lines.Any(x => x.StartsWith($"{availableDate:yyyyMMdd},"))) ||
                universeDate == availableDate && File.Exists(UniversePath(_processedDataDirectory, universeDate)))
            {
                // Live reads a ticker's rows of a day, and a universe file, once: a later run in the window adds these
                Log.Trace($"QuiverInsiderTradingDataDownloader.Flush(): {availableDate:yyyyMMdd} is delivered, nothing to add");
                return true;
            }

            // A fetched row reaches universe files dated from the first day fetched on
            var inUniverse = Directory.Exists(Path.Combine(_processedDataDirectory, "universe"))
                ? Directory.EnumerateFiles(Path.Combine(_processedDataDirectory, "universe"), "*.csv")
                    .Where(x => string.CompareOrdinal(Path.GetFileNameWithoutExtension(x), $"{_firstFetched:yyyyMMdd}") >= 0)
                    .SelectMany(ReadDelivered)
                    .Select(Identity)
                    .ToHashSet()
                : [];

            var mapFileProvider = new LocalZipMapFileProvider();
            mapFileProvider.Initialize(new DefaultDataProvider());

            var failed = 0;
            foreach (var (ticker, rows) in _insiderTradingByTicker)
            {
                try
                {
                    SaveContentToFile(ticker, delivered[ticker], rows, availableDate);

                    var sid = SecurityIdentifier.GenerateEquity(ticker, Market.USA, true, mapFileProvider, availableDate);
                    if (sid.Date == SecurityIdentifier.DefaultDate || sid.ToString().Contains(" 2T"))
                    {
                        Log.Trace($"QuiverInsiderTradingDataDownloader.Flush(): {ticker} is not mapped on {availableDate:yyyyMMdd}, left out of the universe");
                        continue;
                    }
                    _universeAdded.AddRange(rows.Where(x => !inUniverse.Contains($"{ticker},{x}")).Select(x => $"{sid},{ticker},{x}"));
                }
                catch (Exception e)
                {
                    failed++;
                    Log.Error(e, $"QuiverInsiderTradingDataDownloader.Flush(): Failed to write data for ticker '{ticker}'");
                }
            }
            return failed == 0;
        }

        /// <summary>
        /// Writes the rows collected by <see cref="Flush"/> to the universe file of the day they become available, or
        /// of Monday for a weekend day. Files live has read are never rewritten: their rows reached live algorithms.
        /// </summary>
        /// <param name="availableDate">The UTC day the rows become available, as given to <see cref="Flush"/></param>
        /// <returns>True if the universe file was written or there was nothing to add</returns>
        public bool ProcessUniverse(DateTime availableDate)
        {
            if (_universeAdded.Count == 0)
            {
                Log.Trace("QuiverInsiderTradingDataDownloader.ProcessUniverse(): No new rows");
                return true;
            }

            try
            {
                var universeDate = UniverseDate(availableDate);
                // A Friday or Saturday run adds to the Monday file an earlier run delivered; live has not read it yet
                var lines = ReadDelivered(UniversePath(_processedDataDirectory, universeDate))
                    .Concat(_universeAdded)
                    .OrderBy(x => x);
                File.WriteAllLines(UniversePath(_destinationFolder, universeDate), lines);
            }
            catch (Exception e)
            {
                Log.Error(e);
                return false;
            }
            return true;
        }

        /// <summary>
        /// Appends to a ticker's delivered file the fetched rows it does not hold yet; the rows it holds keep their day.
        /// </summary>
        /// <param name="ticker">The ticker</param>
        /// <param name="lines">The ticker's delivered rows</param>
        /// <param name="contents">Fetched rows, without the day they become available</param>
        /// <param name="availableDate">The day the new rows become available</param>
        private void SaveContentToFile(string ticker, List<string> lines, IEnumerable<string> contents, DateTime availableDate)
        {
            var held = lines.Select(Identity).ToHashSet();

            var added = contents
                .Select(x => $"{availableDate:yyyyMMdd},{x}")
                .Where(x => !held.Contains(Identity(x)))
                .ToList();
            if (added.Count == 0)
            {
                return;
            }
            File.WriteAllLines(Path.Combine(_destinationFolder, $"{ticker.ToLowerInvariant()}.csv"), lines.Concat(added));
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

        private static string UniversePath(string datasetFolder, DateTime date) => Path.Combine(datasetFolder, "universe", $"{date:yyyyMMdd}.csv");

        private static List<string> ReadDelivered(string path) =>
            File.Exists(path) ? [.. File.ReadAllLines(path).Where(x => !string.IsNullOrWhiteSpace(x))] : [];

        /// <summary>
        /// A trade's row without the day it became available, or a universe row without its security
        /// </summary>
        private static string Identity(string line) => line[(line.IndexOf(',') + 1)..];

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
