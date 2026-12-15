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
    /// fetch window. A recent delivered row only one output holds, as after a partial publication, gets the other.
    /// </summary>
    /// <param name="destinationFolder">The folder the run writes</param>
    /// <param name="processedFolder">The folder of the delivered files</param>
    /// <param name="identity">What identifies a row when Quiver re-uploads it, the whole row by default</param>
    /// <remarks>Rows are a ticker file's line without its first column, the day it becomes available, and a
    /// universe file's line without its first two columns, the security and its ticker. A row belongs to the company
    /// its ticker named on its map date, and is delivered once the universe holds it under that company's security
    /// and, while the company is listed, the file its subscription reads on the row's day holds it.</remarks>
    public class QuiverDeliveryQueue(string destinationFolder, string processedFolder, Func<string, string> identity = null)
    {
        /// <summary>
        /// The dataset's file of rows not yet in both delivered outputs: no ticker file, since a ticker has no '_'
        /// </summary>
        public const string PendingFileName = "_pending.csv";

        /// <summary>
        /// The days of delivered rows a run checks for the other output
        /// </summary>
        public const int ReconcileDays = 30;

        // A row's two outputs are dated this close: a run writes both within a weekend, a repair within ReconcileDays
        private const int OutputsApartDays = ReconcileDays + 5;

        private readonly Func<string, string> _identity = identity ?? (x => x);
        private readonly Dictionary<(string Ticker, string Id), Entry> _rows = [];
        private readonly Dictionary<string, Dictionary<string, List<DateTime>>> _tickerFiles = [];

        /// <summary>
        /// Queues a fetched row
        /// </summary>
        /// <param name="ticker">The ticker the row names its company by</param>
        /// <param name="row">The row without the day it becomes available</param>
        /// <param name="mapDate">The date the ticker named the company: the row's own date, never its delivery</param>
        /// <param name="labeled">When Quiver labeled the row with the ticker, its upload, when later than its date</param>
        public void Add(string ticker, string row, DateTime mapDate, DateTime? labeled = null) =>
            Add(new(ticker, row, mapDate.Date, labeled?.Date, null));

        private void Add(Entry entry)
        {
            var key = (entry.Ticker, _identity(entry.Row));
            if (_rows.TryGetValue(key, out var queued))
            {
                // A row Quiver lists twice is published once, as its earliest copy, under the security it was given
                entry = (entry.MapDate < queued.MapDate ? entry : queued) with { Sid = queued.Sid ?? entry.Sid };
            }
            _rows[key] = entry;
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
                var parts = line.Split(',', 5);
                if (parts.Length == 5 && TryParseDate(parts[0], out var mapDate))
                {
                    Add(new(parts[3], parts[4], mapDate, TryParseDate(parts[1], out var labeled) ? labeled : null, parts[2].Length > 0 ? parts[2] : null));
                }
            }
            // Without map files neither the company nor its file is known: a raw ticker file may be another company's
            if (!map.Available)
            {
                Log.Trace($"QuiverDeliveryQueue.Publish(): No map files, {_rows.Count} rows wait for the next run");
                return WritePending(_rows.Values.Select(x => new QueuedRow(x, _identity(x.Row), null)));
            }

            Dictionary<(string Owner, string Id), QueuedRow> rows = [];
            foreach (var (key, entry) in _rows)
            {
                var issuer = (entry.Sid != null ? map.Issuer(entry.Sid) : null) ?? map.Find(key.Ticker, entry.MapDate, entry.Labeled);
                rows.TryAdd((issuer?.Sid ?? $"?{key.Ticker}", key.Id), new(entry, key.Id, issuer));
            }

            // A recent row only one output holds, as when a run's files were published in part, gets the other, for
            // the company that output gave it: the one reading the ticker file that day, or the universe's security
            var cutoff = tickerDate.AddDays(-ReconcileDays);
            var recent = ReadRecentTickerRows(cutoff);
            foreach (var (ticker, date, row) in recent)
            {
                if (map.Reader(ticker, date) is { } reader)
                {
                    var id = _identity(row);
                    rows.TryAdd((reader.Sid, id), new(new(ticker, row, date.AddDays(-OutputsApartDays), null, reader.Sid), id, reader));
                }
            }
            foreach (var (date, line) in ReadUniverse(cutoff))
            {
                if (map.Issuer(line[0]) is { } issuer)
                {
                    var id = _identity(line[2]);
                    rows.TryAdd((issuer.Sid, id), new(new(line[1], line[2], date.AddDays(-OutputsApartDays), null, issuer.Sid), id, issuer));
                }
            }
            if (rows.Count == 0)
            {
                return WritePending([]);
            }

            // Both outputs of a row are dated after its map date: a filing's universe row a weekend later at most
            var inUniverse = ReadUniverse(rows.Values.Min(x => x.From)).Select(x => (Sid: x.Line[0], Id: _identity(x.Line[2]))).ToHashSet();
            bool InUniverse(QueuedRow x) => x.Issuer != null && inUniverse.Contains((x.Issuer.Sid, x.Id));

            // A subscription reads the file of its company's ticker on the row's day; a delisted company has none
            var files = rows.Values.ToDictionary(x => x, x => x.Issuer == null ? x.Entry.Ticker : x.Issuer.Ticker(tickerDate));
            bool TickerMissing(QueuedRow x) => files[x] != null && !InTickerFile(x);
            bool Waiting(QueuedRow x) => x.Issuer == null || TickerMissing(x) || !InUniverse(x);

            // Live reads a ticker's rows of a day, and a universe file, once
            if (universeRead || recent.Any(x => x.Date == tickerDate))
            {
                var waiting = rows.Values.Where(Waiting).ToList();
                Log.Trace($"QuiverDeliveryQueue.Publish(): {tickerDate:yyyyMMdd} is delivered, {waiting.Count} rows wait for the next run");
                return WritePending(waiting.Select(x => Pinned(x, InUniverse(x))));
            }

            var pending = new List<QueuedRow>();
            var universeAdded = new List<string>();
            try
            {
                Directory.CreateDirectory(destinationFolder);
                foreach (var file in rows.Values.Where(TickerMissing).GroupBy(x => files[x], x => x))
                {
                    var name = $"{file.Key.ToLowerInvariant()}.csv";
                    File.WriteAllLines(Path.Combine(destinationFolder, name),
                        ReadLines(Path.Combine(processedFolder, name)).Concat(file.Select(x => $"{tickerDate:yyyyMMdd},{x.Entry.Row}")));
                }

                foreach (var row in rows.Values)
                {
                    var added = row.Issuer != null && !InUniverse(row);
                    if (added)
                    {
                        universeAdded.Add($"{row.Issuer.Sid},{row.Issuer.Ticker(universeDate) ?? row.Issuer.LastTicker},{row.Entry.Row}");
                    }
                    // Kept until a run sees both outputs delivered, so a partial publication is completed once
                    if (Waiting(row))
                    {
                        pending.Add(Pinned(row, row.Issuer != null));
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
        /// A queued row with its company
        /// </summary>
        /// <param name="Issuer">Null when the ticker does not map</param>
        private sealed record QueuedRow(Entry Entry, string Id, QuiverIssuer Issuer)
        {
            /// <summary>
            /// The first day either output of the row can be dated
            /// </summary>
            public DateTime From => Entry.MapDate.AddDays(-3);
        }

        /// <param name="Ticker">The ticker the row names its company by</param>
        /// <param name="MapDate">The date that ticker named the company, or for a recovered row a day before both
        /// its outputs</param>
        /// <param name="Labeled">When Quiver labeled the row with the ticker</param>
        /// <param name="Sid">The security the universe holds the row under, which a later map does not change</param>
        private sealed record Entry(string Ticker, string Row, DateTime MapDate, DateTime? Labeled, string Sid);

        private static QueuedRow Pinned(QueuedRow row, bool inUniverse) =>
            inUniverse ? row with { Entry = row.Entry with { Sid = row.Issuer.Sid } } : row;

        /// <summary>
        /// Whether the row is delivered to the file its company's subscription reads on the delivered row's day
        /// </summary>
        private bool InTickerFile(QueuedRow row)
        {
            if (row.Issuer == null)
            {
                return TickerFile(row.Entry.Ticker).TryGetValue(row.Id, out var dates) && dates.Any(x => x >= row.From);
            }
            return row.Issuer.Tickers(row.From).Append(row.Entry.Ticker).Distinct().Any(ticker =>
                TickerFile(ticker).TryGetValue(row.Id, out var dates) && dates.Any(x => x >= row.From && row.Issuer.Ticker(x) == ticker));
        }

        /// <summary>
        /// The delivered rows of a ticker file, by their identity, with their dates
        /// </summary>
        private Dictionary<string, List<DateTime>> TickerFile(string ticker)
        {
            if (!_tickerFiles.TryGetValue(ticker, out var rows))
            {
                _tickerFiles[ticker] = rows = [];
                foreach (var line in ReadLines(Path.Combine(processedFolder, $"{ticker.ToLowerInvariant()}.csv")))
                {
                    var comma = line.IndexOf(',');
                    if (comma > 0 && TryParseDate(line[..comma], out var date))
                    {
                        var id = _identity(line[(comma + 1)..]);
                        if (!rows.TryGetValue(id, out var dates))
                        {
                            rows[id] = dates = [];
                        }
                        dates.Add(date);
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
                    rows.Select(x => $"{x.Entry.MapDate:yyyyMMdd},{x.Entry.Labeled:yyyyMMdd},{x.Entry.Sid},{x.Entry.Ticker},{x.Entry.Row}").OrderBy(x => x, StringComparer.Ordinal));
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
