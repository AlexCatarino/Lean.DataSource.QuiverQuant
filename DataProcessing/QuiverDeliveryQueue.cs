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
using System.Text;
using QuantConnect.Logging;

namespace QuantConnect.DataProcessing
{
    /// <summary>
    /// Publishes a dataset's fetched rows once each, to its ticker files and its universe, in files live has not read.
    /// A row a run cannot publish yet (a second run on a day, a ticker that does not map yet, map files missing) stays
    /// in the dataset's pending file until both delivered outputs hold it, so a later run publishes it whatever its
    /// fetch window. A recent delivered ticker row the universe lacks, as after a partial publication, is added to it.
    /// </summary>
    /// <param name="destinationFolder">The folder the run writes</param>
    /// <param name="processedFolder">The folder of the delivered files</param>
    /// <param name="identity">What identifies a row when Quiver re-uploads it, the whole row by default</param>
    /// <remarks>Rows are a ticker file's line without its first column, the day it becomes available, and a
    /// universe file's line without its first two columns, the security and its ticker</remarks>
    public class QuiverDeliveryQueue(string destinationFolder, string processedFolder, Func<string, string> identity = null)
    {
        /// <summary>
        /// The dataset's file of rows not yet in both delivered outputs: no ticker file, since a ticker has no '_'
        /// </summary>
        public const string PendingFileName = "_pending.csv";

        /// <summary>
        /// The days of delivered ticker rows a run checks against the universe
        /// </summary>
        public const int ReconcileDays = 30;

        private readonly Func<string, string> _identity = identity ?? (x => x);
        private readonly Dictionary<(string Ticker, string Id), Entry> _rows = [];
        private readonly Dictionary<string, Dictionary<string, DateTime>> _tickerFiles = [];

        /// <summary>
        /// Queues a fetched row
        /// </summary>
        /// <param name="ticker">The ticker the row names its company by</param>
        /// <param name="row">The row without the day it becomes available</param>
        /// <param name="mapDate">The date the ticker named the company: the row's own date, never its delivery</param>
        public void Add(string ticker, string row, DateTime mapDate) => Add(ticker, row, mapDate.Date, null);

        private void Add(string ticker, string row, DateTime mapDate, DateTime? universeDate)
        {
            var key = (ticker, _identity(row));
            if (!_rows.TryGetValue(key, out var entry))
            {
                _rows[key] = new(row, mapDate, universeDate);
                return;
            }
            // A row Quiver lists twice is published once, as its earliest copy
            var earlier = mapDate < entry.MapDate;
            _rows[key] = new(earlier ? row : entry.Row, earlier ? mapDate : entry.MapDate, entry.UniverseDate ?? universeDate);
        }

        /// <summary>
        /// Appends the queued rows no delivered ticker file holds, dated <paramref name="tickerDate"/>, to the file a
        /// subscription to their company reads then, adds to the universe file of <paramref name="universeDate"/>
        /// the rows of mapped tickers no universe file holds, and writes the pending file.
        /// </summary>
        /// <param name="tickerDate">The first column of the rows this run adds to ticker files</param>
        /// <param name="universeDate">The universe file this run adds to</param>
        /// <param name="universeRead">Whether live may have read that universe file already</param>
        /// <param name="map">The US Equity map files</param>
        /// <returns>False when a file could not be written</returns>
        public bool Publish(DateTime tickerDate, DateTime universeDate, bool universeRead, QuiverEquityMap map)
        {
            foreach (var line in ReadLines(Path.Combine(processedFolder, PendingFileName)))
            {
                var parts = line.Split(',', 4);
                if (parts.Length == 4 && TryParseDate(parts[0], out var mapDate))
                {
                    Add(parts[2], parts[3], mapDate, TryParseDate(parts[1], out var date) ? date : null);
                }
            }

            // Only delivered files count: a failed run's output is not published
            var cutoff = tickerDate.AddDays(-ReconcileDays);
            var recent = ReadRecentTickerRows(cutoff);
            var rows = _rows.Select(x => Resolve(x.Key, x.Value, map)).ToList();

            // A recent row only one output holds, as when a run's files were published in part, gets the other
            var queued = rows.SelectMany(x => x.Files.Select(file => (file, x.Id))).ToHashSet();
            if (map.Available)
            {
                foreach (var (ticker, date, row) in recent.Where(x => !queued.Contains((x.Ticker, _identity(x.Row)))))
                {
                    var key = (ticker, _identity(row));
                    if (map.Find(ticker, date) != null && _rows.TryAdd(key, new(row, date, null)))
                    {
                        rows.Add(Resolve(key, _rows[key], map));
                    }
                }
            }
            var inRecent = recent.Select(x => (x.Ticker, _identity(x.Row))).ToHashSet();
            // A universe row's ticker row is dated within two days of it
            foreach (var (date, line) in ReadUniverse(cutoff.AddDays(3)))
            {
                var key = (line[1], _identity(line[2]));
                if (!inRecent.Contains(key) && !queued.Contains(key) && _rows.TryAdd(key, new(line[2], date, date)))
                {
                    rows.Add(Resolve(key, _rows[key], map));
                }
            }
            if (rows.Count == 0)
            {
                return WritePending([]);
            }

            // A row reaches universe files dated from the day before its ticker row, or the file this queue wrote
            var from = rows.Where(x => x.Issuer != null)
                .Select(x => x.Entry.UniverseDate ?? x.Delivered?.AddDays(-1) ?? DateTime.MaxValue)
                .Append(cutoff.AddDays(-1))
                .Min();
            var inUniverse = ReadUniverse(from).Select(x => (Sid: x.Line[0], Id: _identity(x.Line[2]))).ToHashSet();
            bool InUniverse(QueuedRow x) => x.Issuer != null && inUniverse.Contains((x.Issuer.Sid, x.Id));

            // A subscription reads the file of its company's ticker on the row's day, which a rename changes
            var files = rows.Where(x => x.Delivered == null).ToDictionary(x => x, x => map.FileTicker(x.Issuer, x.Ticker, tickerDate));
            foreach (var row in files.Where(x => x.Value == null).Select(x => x.Key))
            {
                Log.Trace($"QuiverDeliveryQueue.Publish(): {row.Issuer.Sid} is delisted and another company has its ticker, its row is left out of the ticker files: {row.Entry.Row}");
            }
            bool Waiting(QueuedRow x) => x.Delivered == null && files[x] != null || x.Issuer == null || !InUniverse(x);

            // Live reads a ticker's rows of a day, and a universe file, once
            if (universeRead || recent.Any(x => x.Date == tickerDate))
            {
                var waiting = rows.Where(Waiting).ToList();
                Log.Trace($"QuiverDeliveryQueue.Publish(): {tickerDate:yyyyMMdd} is delivered, {waiting.Count} rows wait for the next run");
                return WritePending(waiting);
            }

            var pending = new List<QueuedRow>();
            var universeAdded = new List<string>();
            try
            {
                Directory.CreateDirectory(destinationFolder);
                foreach (var file in files.Where(x => x.Value != null).GroupBy(x => x.Value, x => x.Key))
                {
                    var name = $"{file.Key.ToLowerInvariant()}.csv";
                    File.WriteAllLines(Path.Combine(destinationFolder, name),
                        ReadLines(Path.Combine(processedFolder, name)).Concat(file.Select(x => $"{tickerDate:yyyyMMdd},{x.Entry.Row}")));
                }

                foreach (var row in rows)
                {
                    var added = row.Issuer != null && !InUniverse(row);
                    if (added)
                    {
                        universeAdded.Add($"{row.Issuer.Sid},{row.Issuer.Ticker(universeDate) ?? row.Issuer.LastTicker},{row.Entry.Row}");
                    }
                    // Kept until a run sees both outputs delivered, so a partial publication is completed once
                    if (added || Waiting(row))
                    {
                        pending.Add(added ? row with { Entry = row.Entry with { UniverseDate = universeDate } } : row);
                    }
                }

                if (universeAdded.Count > 0)
                {
                    var name = $"{universeDate:yyyyMMdd}.csv";
                    // A file dated after the run's day may be delivered already; live has not read it yet
                    var lines = ReadLines(Path.Combine(processedFolder, "universe", name)).Concat(universeAdded).Distinct().OrderBy(x => x, StringComparer.Ordinal);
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
        /// A queued row with its company and where it is delivered
        /// </summary>
        /// <param name="Issuer">Null when the ticker does not map, or the map files are not available</param>
        /// <param name="Files">The ticker files that may hold it</param>
        /// <param name="Delivered">The date of its delivered ticker row</param>
        private sealed record QueuedRow(string Ticker, string Id, Entry Entry, QuiverIssuer Issuer, HashSet<string> Files, DateTime? Delivered);

        /// <param name="UniverseDate">The universe file this queue last added the row to</param>
        private sealed record Entry(string Row, DateTime MapDate, DateTime? UniverseDate);

        private QueuedRow Resolve((string Ticker, string Id) key, Entry entry, QuiverEquityMap map)
        {
            QuiverIssuer issuer = null;
            if (map.Available)
            {
                try
                {
                    issuer = map.Find(key.Ticker, entry.MapDate);
                }
                catch (Exception e)
                {
                    Log.Error(e, $"QuiverDeliveryQueue.Publish(): Could not map {key.Ticker} on {entry.MapDate:yyyyMMdd}, its row stays pending");
                }
            }
            // A renamed company's row may be in the file of any of its tickers since, or of its last one past its delisting
            HashSet<string> files = [key.Ticker];
            if (issuer != null)
            {
                files.UnionWith(issuer.Tickers(entry.MapDate));
                files.Add(issuer.LastTicker);
            }
            var delivered = files.Select(x => TickerFile(x).TryGetValue(key.Id, out var date) ? date : (DateTime?)null).Min();
            return new(key.Ticker, key.Id, entry, issuer, files, delivered);
        }

        /// <summary>
        /// The delivered rows of a ticker file, by their identity, with their date
        /// </summary>
        private Dictionary<string, DateTime> TickerFile(string ticker)
        {
            if (!_tickerFiles.TryGetValue(ticker, out var rows))
            {
                _tickerFiles[ticker] = rows = [];
                foreach (var line in ReadLines(Path.Combine(processedFolder, $"{ticker.ToLowerInvariant()}.csv")))
                {
                    var comma = line.IndexOf(',');
                    if (comma > 0 && TryParseDate(line[..comma], out var date))
                    {
                        rows.TryAdd(_identity(line[(comma + 1)..]), date);
                    }
                }
            }
            return rows;
        }

        /// <summary>
        /// The delivered universe rows dated from a day: security, ticker and row
        /// </summary>
        private IEnumerable<(DateTime Date, string[] Line)> ReadUniverse(DateTime from)
        {
            var folder = Path.Combine(processedFolder, "universe");
            if (!Directory.Exists(folder))
            {
                yield break;
            }
            foreach (var path in Directory.EnumerateFiles(folder, "*.csv"))
            {
                if (TryParseDate(Path.GetFileNameWithoutExtension(path), out var date) && date >= from)
                {
                    foreach (var line in ReadLines(path).Select(x => x.Split(',', 3)).Where(x => x.Length == 3))
                    {
                        yield return (date, line);
                    }
                }
            }
        }

        /// <summary>
        /// The delivered ticker rows dated from a day
        /// </summary>
        private List<(string Ticker, DateTime Date, string Row)> ReadRecentTickerRows(DateTime from)
        {
            List<(string, DateTime, string)> recent = [];
            if (!Directory.Exists(processedFolder))
            {
                return recent;
            }
            foreach (var path in Directory.EnumerateFiles(processedFolder, "*.csv"))
            {
                var ticker = Path.GetFileNameWithoutExtension(path).ToUpperInvariant();
                if (ticker.StartsWith('_'))
                {
                    continue;
                }
                foreach (var line in ReadTail(path, from))
                {
                    var comma = line.IndexOf(',');
                    if (comma > 0 && TryParseDate(line[..comma], out var date) && date >= from)
                    {
                        recent.Add((ticker, date, line[(comma + 1)..]));
                    }
                }
            }
            return recent;
        }

        /// <summary>
        /// The last lines of a file, back past the first one dated before a day: a run appends the rows of its day
        /// </summary>
        private static List<string> ReadTail(string path, DateTime from)
        {
            const int chunk = 1 << 16;
            using (var stream = File.OpenRead(path))
            {
                if (stream.Length > chunk)
                {
                    stream.Seek(-chunk, SeekOrigin.End);
                    var buffer = new byte[chunk];
                    stream.ReadExactly(buffer);
                    // The chunk may start inside a line
                    List<string> lines = [.. Encoding.UTF8.GetString(buffer).Split('\n').Skip(1).Select(x => x.TrimEnd('\r')).Where(x => x.Length > 0)];
                    if (lines.Count > 0 && TryParseDate(lines[0].Split(',')[0], out var first) && first < from)
                    {
                        return lines;
                    }
                }
            }
            return ReadLines(path);
        }

        private bool WritePending(IEnumerable<QueuedRow> rows)
        {
            try
            {
                File.WriteAllLines(Path.Combine(Directory.CreateDirectory(destinationFolder).FullName, PendingFileName),
                    rows.Select(x => $"{x.Entry.MapDate:yyyyMMdd},{x.Entry.UniverseDate:yyyyMMdd},{x.Ticker},{x.Entry.Row}").OrderBy(x => x, StringComparer.Ordinal));
            }
            catch (Exception e)
            {
                Log.Error(e, "QuiverDeliveryQueue.Publish(): Failed to write the pending rows");
                return false;
            }
            return true;
        }

        private static bool TryParseDate(string value, out DateTime date) =>
            DateTime.TryParseExact(value, "yyyyMMdd", CultureInfo.InvariantCulture, DateTimeStyles.None, out date);

        private static List<string> ReadLines(string path) =>
            File.Exists(path) ? [.. File.ReadAllLines(path).Where(x => !string.IsNullOrWhiteSpace(x))] : [];
    }
}
