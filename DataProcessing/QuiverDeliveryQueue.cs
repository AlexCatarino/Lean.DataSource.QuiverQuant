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
using System.Globalization;
using System.IO;
using System.Linq;
using QuantConnect.Data.Auxiliary;
using QuantConnect.Interfaces;
using QuantConnect.Lean.Engine.DataFeeds;
using QuantConnect.Logging;

namespace QuantConnect.DataProcessing
{
    /// <summary>
    /// Publishes a dataset's fetched rows once each, to its ticker files and its universe, in files live has not read.
    /// A row a run cannot publish yet (a second run on a day, a ticker that does not map yet) stays in the dataset's
    /// pending file until both delivered outputs hold it, so a later run publishes it whatever its fetch window.
    /// </summary>
    /// <remarks>Rows are a ticker file's line without its first column, the day it becomes available, and a
    /// universe file's line without its first column, the security</remarks>
    public class QuiverDeliveryQueue(string destinationFolder, string processedFolder)
    {
        /// <summary>
        /// The dataset's file of rows not yet in both delivered outputs: no ticker file, since a ticker has no '_'
        /// </summary>
        public const string PendingFileName = "_pending.csv";

        /// <summary>
        /// The days a row whose ticker does not map stays pending, counted from the date it is mapped on
        /// </summary>
        public const int PendingDays = 90;

        // Each row's date to map its ticker on, the earliest seen
        private readonly Dictionary<(string Ticker, string Row), DateTime> _rows = [];

        /// <summary>
        /// The number of rows queued, pending ones included once <see cref="Publish"/> read them
        /// </summary>
        public int Count => _rows.Count;

        /// <summary>
        /// Queues a fetched row
        /// </summary>
        /// <param name="ticker">The ticker, as its file is named</param>
        /// <param name="row">The row without the day it becomes available</param>
        /// <param name="mapDate">The date the ticker named the company: the row's own date, never its delivery</param>
        public void Add(string ticker, string row, DateTime mapDate)
        {
            var key = (ticker, row);
            if (!_rows.TryGetValue(key, out var date) || mapDate < date)
            {
                _rows[key] = mapDate.Date;
            }
        }

        /// <summary>
        /// Appends to the ticker files the queued rows they do not hold, dated <paramref name="tickerDate"/>, adds to
        /// the universe file of <paramref name="universeDate"/> the rows of mapped tickers no universe file holds,
        /// and writes the pending file.
        /// </summary>
        /// <param name="tickerDate">The first column of the rows this run adds to ticker files</param>
        /// <param name="universeDate">The universe file this run adds to</param>
        /// <param name="universeRead">Whether live may have read that universe file already</param>
        /// <param name="resolve">The security of a ticker on a date, null when it does not map</param>
        /// <returns>False when a file could not be written</returns>
        public bool Publish(DateTime tickerDate, DateTime universeDate, bool universeRead, Func<string, DateTime, string> resolve)
        {
            foreach (var line in ReadLines(Path.Combine(processedFolder, PendingFileName)))
            {
                var parts = line.Split(',', 3);
                if (parts.Length == 3 && DateTime.TryParseExact(parts[0], "yyyyMMdd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var mapDate))
                {
                    Add(parts[1], parts[2], mapDate);
                }
            }
            if (_rows.Count == 0)
            {
                return WritePending([]);
            }

            // Only delivered files count: a failed run's output is not published
            var tickerFiles = _rows.Keys.Select(x => x.Ticker).Distinct()
                .ToDictionary(x => x, x => ReadLines(Path.Combine(processedFolder, $"{x.ToLowerInvariant()}.csv")));
            var inTickerFile = tickerFiles.SelectMany(x => x.Value.Select(line => (x.Key, Identity(line)))).ToHashSet();
            // A row reaches universe files dated from the day its ticker is mapped on
            var firstDate = $"{_rows.Values.Min():yyyyMMdd}";
            var universeFolder = Path.Combine(processedFolder, "universe");
            var inUniverse = Directory.Exists(universeFolder)
                ? Directory.EnumerateFiles(universeFolder, "*.csv")
                    .Where(x => string.CompareOrdinal(Path.GetFileNameWithoutExtension(x), firstDate) >= 0)
                    .SelectMany(ReadLines)
                    .Select(Identity)
                    .ToHashSet()
                : [];
            bool Delivered((string Ticker, string Row) x) => inTickerFile.Contains(x) && inUniverse.Contains($"{x.Ticker},{x.Row}");

            // Live reads a ticker's rows of a day, and a universe file, once
            if (universeRead || tickerFiles.Values.Any(lines => lines.Any(x => x.StartsWith($"{tickerDate:yyyyMMdd},", StringComparison.Ordinal))))
            {
                var waiting = _rows.Where(x => !Delivered(x.Key)).ToList();
                Log.Trace($"QuiverDeliveryQueue.Publish(): {tickerDate:yyyyMMdd} is delivered, {waiting.Count} rows wait for the next run");
                return WritePending(waiting);
            }

            var universeAdded = new List<string>();
            var pending = new List<KeyValuePair<(string Ticker, string Row), DateTime>>();
            try
            {
                Directory.CreateDirectory(destinationFolder);
                foreach (var group in _rows.GroupBy(x => x.Key.Ticker))
                {
                    var ticker = group.Key;
                    var added = group.Where(x => !inTickerFile.Contains(x.Key)).Select(x => $"{tickerDate:yyyyMMdd},{x.Key.Row}").ToList();
                    if (added.Count > 0)
                    {
                        File.WriteAllLines(Path.Combine(destinationFolder, $"{ticker.ToLowerInvariant()}.csv"), tickerFiles[ticker].Concat(added));
                    }

                    foreach (var row in group)
                    {
                        if (Delivered(row.Key))
                        {
                            continue;
                        }
                        // Kept until a run sees both outputs delivered, so a partial publication is completed once
                        if (!inUniverse.Contains($"{ticker},{row.Key.Row}"))
                        {
                            if (resolve(ticker, row.Value) is { } sid)
                            {
                                universeAdded.Add($"{sid},{ticker},{row.Key.Row}");
                            }
                            else if (row.Value < tickerDate.AddDays(-PendingDays))
                            {
                                Log.Trace($"QuiverDeliveryQueue.Publish(): {ticker} has not mapped in {PendingDays} days, its row is left out of the universe: {row.Key.Row}");
                                continue;
                            }
                        }
                        pending.Add(row);
                    }
                }

                if (universeAdded.Count > 0)
                {
                    var name = $"{universeDate:yyyyMMdd}.csv";
                    // A file dated after the run's day may be delivered already; live has not read it yet
                    var lines = ReadLines(Path.Combine(universeFolder, name)).Concat(universeAdded).Distinct().OrderBy(x => x, StringComparer.Ordinal);
                    File.WriteAllLines(Path.Combine(Directory.CreateDirectory(Path.Combine(destinationFolder, "universe")).FullName, name), lines);
                }
            }
            catch (Exception e)
            {
                Log.Error(e, "QuiverDeliveryQueue.Publish(): Failed to write the dataset's files");
                return false;
            }
            return WritePending(pending);
        }

        /// <summary>
        /// The security of a US Equity ticker on a date, or null when it does not map then or no map files are found.
        /// Map files are read only when the data folder has them, so a run without them still writes its ticker files.
        /// </summary>
        public static Func<string, DateTime, string> EquityResolver()
        {
            if (!Directory.Exists(Path.Combine(Globals.DataFolder, "equity", "usa", "map_files")))
            {
                Log.Trace("QuiverDeliveryQueue.EquityResolver(): Map files not available, universe rows stay pending");
                return (_, _) => null;
            }

            IMapFileProvider mapFileProvider = new LocalZipMapFileProvider();
            mapFileProvider.Initialize(new DefaultDataProvider());
            var cache = new Dictionary<(string, DateTime), string>();
            return (ticker, date) =>
            {
                if (!cache.TryGetValue((ticker, date), out var sid))
                {
                    try
                    {
                        var security = SecurityIdentifier.GenerateEquity(ticker, Market.USA, true, mapFileProvider, date);
                        sid = security.Date == SecurityIdentifier.DefaultDate || security.ToString().Contains(" 2T", StringComparison.Ordinal)
                            ? null
                            : security.ToString();
                    }
                    catch (Exception e)
                    {
                        Log.Error(e, $"QuiverDeliveryQueue.EquityResolver(): Could not map {ticker} on {date:yyyyMMdd}");
                        sid = null;
                    }
                    cache[(ticker, date)] = sid;
                }
                return sid;
            };
        }

        private bool WritePending(IEnumerable<KeyValuePair<(string Ticker, string Row), DateTime>> rows)
        {
            try
            {
                File.WriteAllLines(Path.Combine(Directory.CreateDirectory(destinationFolder).FullName, PendingFileName),
                    rows.Select(x => $"{x.Value:yyyyMMdd},{x.Key.Ticker},{x.Key.Row}").OrderBy(x => x, StringComparer.Ordinal));
            }
            catch (Exception e)
            {
                Log.Error(e, "QuiverDeliveryQueue.Publish(): Failed to write the pending rows");
                return false;
            }
            return true;
        }

        private static List<string> ReadLines(string path) =>
            File.Exists(path) ? [.. File.ReadAllLines(path).Where(x => !string.IsNullOrWhiteSpace(x))] : [];

        /// <summary>
        /// A line without its first column
        /// </summary>
        private static string Identity(string line) => line[(line.IndexOf(',') + 1)..];
    }
}
