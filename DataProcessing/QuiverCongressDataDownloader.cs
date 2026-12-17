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
using System.Text;
using Newtonsoft.Json;
using QuantConnect.DataSource;
using QuantConnect.Logging;
using QuantConnect.Orders;
using QuantConnect.Securities;
using QuantConnect.Util;

namespace QuantConnect.DataProcessing
{
    /// <summary>
    /// QuiverCongressDataDownloader implementation. https://www.quiverquant.com/
    /// </summary>
    public class QuiverCongressDataDownloader : QuiverDataDownloader
    {
        public const string VendorDataName = "congresstrading";

        private readonly string _destinationFolder;
        private readonly string _universeFolder;

        private readonly string _processedFolder;
        private readonly QuiverDeliveryQueue _queue;

        private const int LookbackDays = 7;

        // Upload dates of Quiver's bulk loads, not of availability: its first load of the history before it
        // (29,793 trades) and its re-upload of every House trade (48,502), both with median filing lags over 900 days
        private static readonly HashSet<DateTime> BulkUploadDays = [new(2020, 7, 26), new(2025, 5, 20)];

        /// <summary>
        /// Creates a new instance of <see cref="QuiverCongress"/>
        /// </summary>
        /// <param name="destinationFolder">The folder where the data will be saved</param>
        /// <param name="processedDataDirectory">The folder with the data already delivered</param>
        /// <param name="apiKey">The QuiverQuant API key</param>
        public QuiverCongressDataDownloader(string destinationFolder, string processedDataDirectory, string apiKey = null)
            : base(100, TimeSpan.FromSeconds(60), apiKey)
        {
            _processedFolder = Path.Combine(processedDataDirectory, VendorName, VendorDataName);
            _destinationFolder = Directory.CreateDirectory(Path.Combine(destinationFolder, VendorName, VendorDataName)).FullName;
            _universeFolder = Directory.CreateDirectory(Path.Combine(_destinationFolder, "universe")).FullName;
            _queue = new QuiverDeliveryQueue(_destinationFolder, _processedFolder, RowDate, Identity);
        }

        /// <summary>
        /// Runs the instance of the object.
        /// </summary>
        /// <returns>True if process all downloads successfully</returns>
        public bool Run()
        {
            Log.Trace($"QuiverCongressDataDownloader.Run(): Start downloading/processing QuiverQuant Congress data");
            var rawCongressData = HttpRequester($"bulk/congresstrading?version=v2").SynchronouslyAwaitTaskResult();
            if (string.IsNullOrWhiteSpace(rawCongressData))
            {
                Log.Trace($@"QuiverCongressDataDownloader.Run(): Received no data - {rawCongressData}");
                return false;
            }
            Log.Trace($@"QuiverCongressDataDownloader.Run(): Received data");
            return Process(rawCongressData, DateTime.UtcNow.Date);
        }

        /// <summary>
        /// Writes the trades of Quiver's bulk congress trading response that are not delivered yet
        /// </summary>
        /// <param name="rawCongressData">The response of bulk/congresstrading</param>
        /// <param name="today">The UTC date of the run</param>
        /// <returns>True if the files were written</returns>
        public bool Process(string rawCongressData, DateTime today)
        {
            try
            {
                var trades = JsonConvert
                    .DeserializeObject<List<RawQuiverCongressDataPoint>>(rawCongressData, _jsonSerializerSettings)!
                    .Where(x =>
                        // We don't have enough information to disambiguate whether this transaction,
                        // known as an "Exchange", is the acquisition or dumping of an asset.
                        x.Transaction != OrderDirection.Hold &&
                        // Stock are represented by null/empty TickerType or "Stock" or "ST" values
                        (string.IsNullOrWhiteSpace(x.TickerType) || x.TickerType is "Stock" or "ST") &&
                        x.ReportDate != null && x.ReportDate <= today)
                    .ToList();
                var map = QuiverEquityMap.Load();
                if (LastDeliveredDate() is not { } lastDate)
                {
                    return FirstBuild(trades, today, map);
                }

                // A week back from the last delivered day, so trades uploaded after a run or during a failed one are
                // added; delivered ones are skipped
                foreach (var trade in trades.Where(x => x.UploadDate >= lastDate.AddDays(-LookbackDays)))
                {
                    _queue.Add(Normalize(trade.Ticker), trade.ToString(), MapDate(trade), Labeled(trade));
                }
                var universeDate = UniverseDate(today);
                // Live reads the file of its current day, so today's file, once delivered, takes no more rows
                var universeRead = universeDate == today && File.Exists(Path.Combine(_processedFolder, "universe", $"{today:yyyyMMdd}.csv"));
                return _queue.Publish(today, universeDate, universeRead, map);
            }
            catch (Exception e) when (e is not UnauthorizedAccessException)
            {
                Log.Error(e);
                return false;
            }
        }

        /// <summary>
        /// Writes the history: a trade is dated when it was both public and in Quiver, the later of the NYSE trading day
        /// after its filing and its upload. A trade uploaded on a bulk day is dated by its filing alone.
        /// </summary>
        private bool FirstBuild(List<RawQuiverCongressDataPoint> trades, DateTime today, QuiverEquityMap map)
        {
            if (!map.Available)
            {
                Log.Error("QuiverCongressDataDownloader.Run(): The first build needs the map files");
                return false;
            }
            var stopwatch = Stopwatch.StartNew();
            var congressTradesByDate = trades
                .Select(x =>
                {
                    var labeled = Labeled(x);
                    // RecordDate is read as the upload date
                    var filedDay = ExchangeHours.GetNextTradingDay(x.ReportDate.Value.Date);
                    x.UploadDate = x.UploadDate is { } uploaded && !BulkUploadDays.Contains(uploaded.Date) && uploaded.Date > filedDay
                        ? uploaded.Date
                        : filedDay;
                    return (Date: x.UploadDate.Value, Trade: x, Labeled: labeled);
                })
                .Where(x => x.Date < today)
                // Quiver can list a trade under several upload dates or formats: it is written once, on its earliest
                // date and by its first label, as a later one can mean another company
                .GroupBy(x => (Normalize(x.Trade.Ticker), Identity(x.Trade.ToString())))
                .Select(x => x.MinBy(y => (y.Date, y.Labeled)))
                // And under two tickers of its company: the ledger keeps the others, which a later label can give another one
                .GroupBy(x => (map.Find(Normalize(x.Trade.Ticker), MapDate(x.Trade), x.Labeled)?.Sid ?? Normalize(x.Trade.Ticker), Identity(x.Trade.ToString())))
                .Select(x => (First: x.MinBy(y => (y.Date, y.Labeled)), Aliases: x.Select(y => Normalize(y.Trade.Ticker)).ToList()))
                .GroupBy(x => x.First.Date, x => (x.First.Trade, x.First.Labeled, x.Aliases))
                .OrderBy(x => x.Key)
                .ToDictionary(x => x.Key, x => x.ToList());
            Log.Trace($"QuiverCongressDataDownloader.Run(): First build: {congressTradesByDate.Sum(x => x.Value.Count)} trades");

            var invalidTickers = new HashSet<string>();
            var congressTradesByTicker = new Dictionary<string, List<string>>();
            var universeRowsByDate = new Dictionary<DateTime, List<string>>();
            foreach (var (processDate, dayTrades) in congressTradesByDate)
            {
                foreach (var (congressTrade, labeled, aliases) in dayTrades)
                {
                    var ticker = Normalize(congressTrade.Ticker);
                    var curRow = congressTrade.ToString();
                    // The ticker names the company on the trade's own date, not on its publication
                    var issuer = map.Find(ticker, MapDate(congressTrade), labeled);
                    if (issuer == null)
                    {
                        invalidTickers.Add($"{ticker} {MapDate(congressTrade):yyyyMMdd}");
                    }

                    // Another company still reads a ticker's file on the day it hands the ticker over
                    var tickerDate = issuer != null && map.IsHandoff(issuer, processDate) ? processDate.AddDays(1) : processDate;
                    var file = map.FileTicker(ticker, issuer, tickerDate);
                    if (file != null)
                    {
                        if (!congressTradesByTicker.TryGetValue(file, out var tickerRows))
                        {
                            congressTradesByTicker[file] = tickerRows = [];
                        }
                        tickerRows.Add($"{tickerDate:yyyyMMdd},{curRow}");
                    }

                    var universeDate = UniverseDate(processDate);
                    _queue.AddDelivered(ticker, curRow, MapDate(congressTrade), labeled, issuer?.Sid, file, tickerDate, issuer == null ? null : universeDate, aliases);
                    if (issuer != null)
                    {
                        if (!universeRowsByDate.TryGetValue(universeDate, out var universeRows))
                        {
                            universeRowsByDate[universeDate] = universeRows = [];
                        }
                        universeRows.Add($"{issuer.Sid},{issuer.Ticker(universeDate) ?? issuer.LastTicker},{curRow}");
                    }
                }
            }
            universeRowsByDate.DoForEach(kvp => SaveContentToFile(_universeFolder, $"{kvp.Key:yyyyMMdd}", kvp.Value));

            if (invalidTickers.Count > 0)
            {
                Log.Trace($"QuiverCongressDataDownloader.Run(): Unmapped tickers on their trade dates, left out of the universe: {Environment.NewLine}{string.Join(", ", invalidTickers.OrderBy(x => x))}");
            }

            congressTradesByTicker.DoForEach(kvp => SaveContentToFile(_destinationFolder, kvp.Key, kvp.Value));
            _queue.WriteLedger();
            Log.Trace($"QuiverCongressDataDownloader.Run(): Coverage: {congressTradesByTicker.Count} securities. Start Date: {congressTradesByDate.Keys.FirstOrDefault():yyyyMMdd}");
            Log.Trace($"QuiverCongressDataDownloader.Run(): Finished in {stopwatch.Elapsed.ToStringInvariant(null)}");
            return true;
        }

        /// <summary>
        /// When Quiver last labeled a trade with its ticker: it relabels past trades with their company's later ticker
        /// </summary>
        private static DateTime? Labeled(RawQuiverCongressDataPoint trade) =>
            trade.LastModified > trade.UploadDate ? trade.LastModified : trade.UploadDate ?? trade.LastModified;

        /// <summary>
        /// The date a trade's ticker named its company: the trade's, else its filing's
        /// </summary>
        private static DateTime MapDate(RawQuiverCongressDataPoint trade) =>
            (trade.TransactionDate == default ? trade.ReportDate.Value : trade.TransactionDate).Date;

        private static string Normalize(string ticker) => ticker.Trim().ToUpperInvariant()
            .Replace("- DEFUNCT", string.Empty)
            .Replace("-DEFUNCT", string.Empty)
            .Replace(" ", string.Empty)
            .Replace("|", string.Empty)
            .Replace("/", ".")
            .Replace("-", ".");

        /// <summary>
        /// The universe file of a day's trades. A file is selected at the end of its day, and a universe selected on
        /// Saturday or Sunday is replaced by Monday's before the open, so Friday's and Saturday's trades go in Sunday's.
        /// </summary>
        private static DateTime UniverseDate(DateTime date) => date.DayOfWeek switch
        {
            DayOfWeek.Friday => date.AddDays(2),
            DayOfWeek.Saturday => date.AddDays(1),
            _ => date
        };

        /// <summary>
        /// What identifies a trade in its row: filing, trade date, member, direction and amount. Quiver resets the
        /// upload date and may reformat other columns when it re-uploads a trade
        /// </summary>
        private static string Identity(string row) => string.Join(",", row.Split(',').Skip(1).Take(6));

        /// <summary>
        /// The date a row's ticker named its company: the trade's, else its filing's
        /// </summary>
        private static DateTime? RowDate(string row)
        {
            var columns = row.Split(',');
            return QuiverDeliveryQueue.ParseDate(columns[2]) is { Year: > 1 } traded ? traded : QuiverDeliveryQueue.ParseDate(columns[1]);
        }

        private static readonly Lazy<SecurityExchangeHours> _exchangeHours =
            new(() => MarketHoursDatabase.FromDataFolder().GetExchangeHours(Market.USA, null, SecurityType.Equity));

        private static SecurityExchangeHours ExchangeHours => _exchangeHours.Value;

        private DateTime? LastDeliveredDate()
        {
            var universe = Path.Combine(_processedFolder, "universe");
            if (!Directory.Exists(universe))
            {
                return null;
            }
            var dates = Directory.EnumerateFiles(universe, "*.csv")
                .Select(x => DateTime.TryParseExact(Path.GetFileNameWithoutExtension(x), "yyyyMMdd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var date) ? date : (DateTime?)null)
                .Where(x => x != null)
                .ToList();
            return dates.Count == 0 ? null : dates.Max();
        }

        /// <summary>
        /// Saves contents to disk, deleting existing zip files
        /// </summary>
        /// <param name="destinationFolder">Final destination of the data</param>
        /// <param name="name">File name</param>
        /// <param name="contents">Contents to write</param>
        private static void SaveContentToFile(string destinationFolder, string name, IEnumerable<string> contents)
        {
            static DateTime CustomParseExact(string line) => DateTime.ParseExact(line.Split(',').First(),
                "yyyyMMdd", CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal);

            var lines = new HashSet<string>(contents);

            var finalLines = (destinationFolder.Contains("universe") ?
                lines.OrderBy(x => x.Split(',').First()) :
                lines.OrderBy(CustomParseExact)).ToList();

            var finalPath = Path.Combine(destinationFolder, $"{name.ToLowerInvariant()}.csv");
            File.WriteAllLines(finalPath, finalLines);
        }

        private class RawQuiverCongressDataPoint : QuiverCongressDataPoint
        {
            /// <summary>
            /// The ticker/symbol for the company
            /// </summary>
            [JsonProperty(PropertyName = "Ticker")]
            public string Ticker { get; set; }

            /// <summary>
            /// The security type
            /// </summary>
            [JsonProperty(PropertyName = "TickerType")]
            public string TickerType { get; set; }

            /// <summary>
            /// The trade size range
            /// </summary>
            [JsonProperty(PropertyName = "Trade_Size_USD")]
            public string TradeSizeRange { get; set; }

            /// <summary>
            /// The date this data was upload to QuiverQuant's database
            /// </summary>
            [JsonProperty(PropertyName = "Quiver_Upload_Time")]
            [JsonConverter(typeof(DateTimeJsonConverter), "yyyy-MM-dd")]
            public DateTime? UploadDate { get; set; }

            /// <summary>
            /// The date this data was last modified on QuiverQuant's database
            /// </summary>
            [JsonProperty(PropertyName = "last_modified")]
            [JsonConverter(typeof(DateTimeJsonConverter), "yyyy-MM-dd")]
            public DateTime? LastModified { get; set; }

            /// <summary>
            /// Formats a string with the Raw Quiver Congress information.
            /// This information does not include the amount, since we will use this
            /// representation to group the trades of the same day, person and direction 
            /// </summary>
            public override string ToString()
            {
                var (min, max) = (double.MaxValue, double.MinValue);
                var tradeSizeRange = new StringBuilder();
                void setRange()
                {
                    var size = double.Parse(tradeSizeRange.ToString());
                    min = Math.Min(min, size);
                    max = Math.Max(max, size);
                    tradeSizeRange.Clear();
                }

                foreach (var c in TradeSizeRange.AsSpan())
                {
                    if (char.IsDigit(c))
                    {
                        tradeSizeRange.Append(c);
                    }
                    else if (c == '-')
                    {
                        setRange();
                    }
                }

                setRange();

                return string.Join(",",
                        $"{UploadDate.ToStringInvariant("yyyyMMdd")}",
                        $"{ReportDate.ToStringInvariant("yyyyMMdd")}",
                        $"{TransactionDate.ToStringInvariant("yyyyMMdd")}",
                        $"{Representative.Trim().Replace(",", ";")}",
                        $"{Transaction}",
                        min == max ? $"{min}," : $"{min},{max}",
                        $"{House}",
                        $"{Party}",
                        $"{District?.Trim()}",
                        $"{State.Trim()}"
                    );
            }
        }

    }
}
