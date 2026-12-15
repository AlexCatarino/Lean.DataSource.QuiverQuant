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
using Newtonsoft.Json;
using QuantConnect.Data.Auxiliary;
using QuantConnect.DataSource;
using QuantConnect.Lean.Engine.DataFeeds;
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

        private readonly string _destinationFolder;
        private readonly string _universeFolder;
        private readonly string _processedDataDirectory;
        // The fetched rows of each ticker, without the column of the day they become available
        private readonly Dictionary<string, HashSet<string>> _lobbyingByTicker = [];
        // The rows this run adds, by ticker, as written to the ticker files
        private readonly Dictionary<string, List<string>> _added = [];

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
            _destinationFolder = Path.Combine(destinationFolder, VendorName, VendorDataName);
            _universeFolder = Path.Combine(_destinationFolder, "universe");
            _processedDataDirectory = Path.Combine(processedDataDirectory, VendorName, VendorDataName);

            Directory.CreateDirectory(_universeFolder);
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
        public bool Run(DateTime processDate)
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
                var ticker = lobbying.Ticker.ToUpperInvariant();
                if (!_lobbyingByTicker.TryGetValue(ticker, out var lines))
                {
                    _lobbyingByTicker[ticker] = lines = [];
                }

                var client = lobbying.Client?.Replace("\n", " ").Replace(",", " ").Trim();
                var issue = lobbying.Issue?.Replace("\n", " ").Replace(",", " ").Trim();
                var specificIssue = lobbying.SpecificIssue?.Replace("\n", " ").Replace(",", " ").Trim();
                // The row's first column is the day it becomes available, so Quiver's date is kept as the last one
                lines.Add($"{client},{issue},{specificIssue},{lobbying.Amount?.ToStringInvariant()},{lobbying.Date:yyyyMMdd}");
            }
        }

        /// <summary>
        /// Appends the fetched records that no ticker file holds yet, available from the start of the given day.
        /// </summary>
        /// <param name="availableDate">The UTC day the rows become available: the day after the run, since live
        /// reads a day's universe file from its start and drops rows added to a file it read</param>
        /// <returns>True on success</returns>
        public bool Flush(DateTime availableDate)
        {
            // A ticker row ends a day after its first column
            var date = availableDate.AddDays(-1);
            // Only delivered rows count: a failed run's output is not published
            var delivered = _lobbyingByTicker.Keys.ToDictionary(x => x, x => ReadDelivered(Path.Combine(_processedDataDirectory, $"{x.ToLowerInvariant()}.csv")));
            var universeDate = UniverseDate(availableDate);
            if (delivered.Values.Any(lines => lines.Any(x => x.StartsWith($"{date:yyyyMMdd},"))) ||
                universeDate == availableDate && File.Exists(Path.Combine(_processedDataDirectory, "universe", $"{universeDate:yyyyMMdd}.csv")))
            {
                // Live reads a ticker's rows of a day, and a universe file, once: a later run in the window adds these
                Log.Trace($"QuiverLobbyingDataDownloader.Flush(): {availableDate:yyyyMMdd} is delivered, nothing to add");
                return true;
            }
            try
            {
                foreach (var (ticker, rows) in _lobbyingByTicker)
                {
                    SaveContentToFile(ticker, delivered[ticker], rows, date);
                }
            }
            catch (Exception e)
            {
                Log.Error(e);
                return false;
            }
            return true;
        }

        /// <summary>
        /// Writes the records this run added to the universe file of the day they become available, or of Monday for
        /// a weekend day. Files live has read are never rewritten: their rows reached live algorithms on their day.
        /// </summary>
        /// <param name="availableDate">The UTC day the rows become available, as given to <see cref="Flush"/></param>
        /// <returns>True if the universe file was written or there was nothing to add</returns>
        public bool ProcessUniverse(DateTime availableDate)
        {
            if (!_canCreateUniverseFiles)
            {
                Log.Trace("QuiverLobbyingDataDownloader.ProcessUniverse(): Map files not available, skipping universe generation");
                return false;
            }
            if (_added.Count == 0)
            {
                Log.Trace("QuiverLobbyingDataDownloader.ProcessUniverse(): No new rows");
                return true;
            }

            try
            {
                var mapFileProvider = new LocalZipMapFileProvider();
                mapFileProvider.Initialize(new DefaultDataProvider());

                var name = $"{UniverseDate(availableDate):yyyyMMdd}.csv";
                // A Friday or Saturday run adds to the Monday file an earlier run delivered; live has not read it yet
                var lines = ReadDelivered(Path.Combine(_processedDataDirectory, "universe", name));
                foreach (var (ticker, rows) in _added)
                {
                    var sid = SecurityIdentifier.GenerateEquity(ticker, Market.USA, true, mapFileProvider, availableDate);
                    foreach (var row in rows)
                    {
                        lines.Add($"{sid},{ticker}{row[row.IndexOf(',')..]}");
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
        /// Appends to a ticker's delivered file the fetched records it does not hold yet; the rows it holds keep their day.
        /// </summary>
        /// <param name="ticker">The ticker</param>
        /// <param name="lines">The ticker's delivered rows</param>
        /// <param name="contents">Fetched rows, without their first column</param>
        /// <param name="date">The first column of the new rows</param>
        private void SaveContentToFile(string ticker, List<string> lines, IEnumerable<string> contents, DateTime date)
        {
            var held = lines.Select(Identity).ToHashSet();

            var added = contents
                .Select(x => $"{date:yyyyMMdd},{x}")
                .Where(x => !held.Contains(Identity(x)))
                .ToList();
            if (added.Count == 0)
            {
                return;
            }
            _added[ticker] = added;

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

        private static List<string> ReadDelivered(string path) =>
            File.Exists(path) ? [.. File.ReadAllLines(path).Where(x => !string.IsNullOrWhiteSpace(x))] : [];

        /// <summary>
        /// A record's row without the day it became available
        /// </summary>
        private static string Identity(string line) => line[(line.IndexOf(',') + 1)..];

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
