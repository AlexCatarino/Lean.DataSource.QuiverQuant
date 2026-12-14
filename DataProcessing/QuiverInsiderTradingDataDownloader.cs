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
        private readonly Dictionary<string, List<string>> _added = [];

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
        /// Appends the fetched rows that no ticker file holds yet, dated the day they become available.
        /// </summary>
        /// <param name="availableDate">The UTC day the rows become available: the day after the run, since live
        /// reads a day's universe file from its start and drops rows added to a file it read</param>
        /// <returns>True on success</returns>
        public bool Flush(DateTime availableDate)
        {
            if (_insiderTradingByTicker.Count == 0)
            {
                Log.Error($"QuiverInsiderTradingDataDownloader.Flush(): No data accumulated; treating run as a failure (likely unable to reach QuiverQuant).");
                return false;
            }

            var failed = 0;
            foreach (var kvp in _insiderTradingByTicker)
            {
                try
                {
                    SaveContentToFile(kvp.Key, kvp.Value, availableDate);
                }
                catch (Exception e)
                {
                    failed++;
                    Log.Error(e, $"QuiverInsiderTradingDataDownloader.Flush(): Failed to write data for ticker '{kvp.Key}'");
                }
            }
            return failed == 0;
        }

        /// <summary>
        /// Writes the rows this run added to the universe file of the day they become available. Earlier files are
        /// never rewritten: their rows reached live algorithms on their day.
        /// </summary>
        /// <param name="availableDate">The UTC day the rows become available, as given to <see cref="Flush"/></param>
        /// <returns>True if the universe file was written or there was nothing to add</returns>
        public bool ProcessUniverse(DateTime availableDate)
        {
            if (!_canCreateUniverseFiles)
            {
                Log.Trace("QuiverInsiderTradingDataDownloader.ProcessUniverse(): Map files not available, skipping universe generation");
                return false;
            }
            if (_added.Count == 0)
            {
                Log.Trace("QuiverInsiderTradingDataDownloader.ProcessUniverse(): No new rows");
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
                    SecurityIdentifier sid;
                    try
                    {
                        sid = SecurityIdentifier.GenerateEquity(ticker, Market.USA, true, mapFileProvider, availableDate);
                    }
                    catch (Exception)
                    {
                        Log.Error($"QuiverInsiderTradingDataDownloader.ProcessUniverse(): Invalid ticker {ticker} on {availableDate:yyyyMMdd}. Skipping.");
                        continue;
                    }
                    if (sid.Date == SecurityIdentifier.DefaultDate || sid.ToString().Contains(" 2T")) continue;

                    foreach (var row in rows)
                    {
                        lines.Add($"{sid},{ticker},{row[(row.IndexOf(',') + 1)..]}");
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
        /// Appends to a ticker's file the fetched rows it does not hold yet; the rows it holds keep their day.
        /// </summary>
        /// <param name="name">File name (ticker)</param>
        /// <param name="contents">Fetched rows, without the day they become available</param>
        /// <param name="availableDate">The day the new rows become available</param>
        private void SaveContentToFile(string name, IEnumerable<string> contents, DateTime availableDate)
        {
            var ticker = name.ToUpperInvariant();
            name = name.ToLowerInvariant();
            var finalPath = Path.Combine(_destinationFolder, $"{name}.csv");
            var existingPath = Path.Combine(_processedDataDirectory, $"{name}.csv");

            List<string> lines = [];
            foreach (var path in new[] { existingPath, finalPath })
            {
                if (File.Exists(path))
                {
                    lines.AddRange(File.ReadAllLines(path).Where(x => !string.IsNullOrWhiteSpace(x)));
                }
            }
            var held = lines.Select(Identity).ToHashSet();

            var added = contents
                .Where(x => !held.Contains(Identity($"{availableDate:yyyyMMdd},{x}")))
                .Select(x => $"{availableDate:yyyyMMdd},{x}")
                .ToList();
            if (added.Count == 0)
            {
                return;
            }
            _added[ticker] = added;

            var finalLines = lines.Distinct().Concat(added)
                .OrderBy(x => DateTime.ParseExact(x.Split(',')[0], "yyyyMMdd", CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal))
                .ToList();

            File.WriteAllLines(finalPath, finalLines);
        }

        /// <summary>
        /// A trade's row without the day it became available and its filing time, which earlier versions left out
        /// when the filing was on the upload day
        /// </summary>
        private static string Identity(string line)
        {
            var columns = line.Split(',');
            // Rows written before the Name column was added have 14 columns: compare them with an empty Name
            return columns.Length >= 15
                ? string.Join(",", columns.Skip(2))
                : string.Join(",", columns.Skip(2).Take(7).Append(string.Empty).Concat(columns.Skip(9)));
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
