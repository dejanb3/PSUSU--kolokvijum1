using System.Diagnostics;
using System.Xml.Linq;

namespace Kolokvijum1;

public class ProcessingSystem
{
    private readonly List<Job> _queue;// lista job-ova kojicekaju obradu, sortirana po prioritetu
    private readonly object _queueLock;

    private readonly HashSet<Guid> _submittedIds;//Skup svih id-ova koji su ikada submitovani , ne priam duplikate
    private readonly Dictionary<Guid, Job> _allJobs;// Dok je Job u _queue, on je u oba. Ali kada worker uzme Job iz _queue, on i dalje ostaje u _allJobs - tako klijent moze da ga nadje i posle obrade.
    private readonly Dictionary<Guid, TaskCompletionSource<int>> _tcsMap;// veza od id to tsc

    private readonly List<JobStats> _completedStats;// istorija svih obrađenih jobova - uspesni i neuspesni
    private readonly object _statsLock;

    private readonly Thread[] _workerThreads; //niz worker threadova
    private volatile bool _isRunning;// kada Stop() postavi ovo na false, svi worker-i staju. voaltile -citaj iz prave memorije

    private readonly int _maxQueueSize;
    private readonly int _timeoutMs;//max vr izvrsavanja

    private int _reportCounter;
    private readonly object _reportLock;

    private static readonly object _logLock = new object();
    public static readonly string OutputDir = Path.Combine(AppContext.BaseDirectory, "output");
    public static readonly string LogFile = Path.Combine(OutputDir, "jobs.log");

    private readonly IJobExecutor _executor;

    public event JobCompletedHandler? JobCompleted;
    public event JobFailedHandler? JobFailed;

    public ProcessingSystem(int workerCount, int maxQueueSize, IJobExecutor? executor = null, int timeoutMs = 2000)
    {
        _queue = new List<Job>();
        _queueLock = new object();
        _submittedIds = new HashSet<Guid>();
        _allJobs = new Dictionary<Guid, Job>();
        _tcsMap = new Dictionary<Guid, TaskCompletionSource<int>>();
        _completedStats = new List<JobStats>();
        _statsLock = new object();
        _isRunning = true;
        _maxQueueSize = maxQueueSize;
        _timeoutMs = timeoutMs;
        _reportCounter = 0;
        _reportLock = new object();
        _executor = executor ?? new DefaultJobExecutor();//?? znaci ako levi operand nije null, koristi njega inace koristi desni

        Directory.CreateDirectory(OutputDir);

        foreach (string file in Directory.GetFiles(OutputDir, "report_*.xml"))
            File.Delete(file);
        if (File.Exists(LogFile))
            File.Delete(LogFile);

        _workerThreads = new Thread[workerCount];
        for (int i = 0; i < workerCount; i++)
        {
            _workerThreads[i] = new Thread(WorkerLoop) { IsBackground = true };
            _workerThreads[i].Start();
        }

        Thread reportThread = new Thread(ReportLoop) { IsBackground = true };
        reportThread.Start();
    }

    public JobHandle? Submit(Job job, out string? rejectReason)
    {
        lock (_queueLock)
        {
            if (_submittedIds.Contains(job.Id))
            {
                rejectReason = "duplicate ID";
                return null;
            }

            if (_queue.Count >= _maxQueueSize)
            {
                rejectReason = "queue full";
                return null;
            }

            rejectReason = null;

            var tcs = new TaskCompletionSource<int>();
            _tcsMap[job.Id] = tcs;
            _submittedIds.Add(job.Id);
            _allJobs[job.Id] = job;
            InsertSorted(job);
            Monitor.Pulse(_queueLock);//budi jedan worker thread koji spava i ceka job

            return new JobHandle { Id = job.Id, Result = tcs.Task };
        }
    }

    public IEnumerable<Job> GetTopJobs(int n)
    {
        lock (_queueLock)
        {
            return _queue.Take(n).ToList();
        }
    }

    public Job? GetJob(Guid id)
    {
        lock (_queueLock)
        {
            _allJobs.TryGetValue(id, out Job? job);
            return job;
        }
    }

    public void Stop()
    {
        _isRunning = false;
        lock (_queueLock)
        {
            Monitor.PulseAll(_queueLock);
        }
    }

    private void InsertSorted(Job job) //sortira po prioritetu ,  manji broj veci prioritet
    {
        int i = 0;
        while (i < _queue.Count && _queue[i].Priority <= job.Priority)
        {
            i++;
        }
        _queue.Insert(i, job);
    }

    private void WorkerLoop()
    {
        while (_isRunning)
        {
            Job? job = null;
            lock (_queueLock)
            {
                while (_queue.Count == 0 && _isRunning)
                {
                    Monitor.Wait(_queueLock, 500);
                }
                if (_queue.Count > 0)
                {
                    job = _queue[0];
                    _queue.RemoveAt(0); //ako ima joba, uzmi prvog (najveci prioritet) i ukloni ga iz reda
                }
            }

            if (job != null) //ako imamo job, obradi ga
            {
                try
                {
                    ProcessJobWithRetry(job);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[ERROR] Unhandled exception for job {job.Id}: {ex.Message}");
                }
            }
        }
    }

    private void ProcessJobWithRetry(Job job)
    {
        const int maxAttempts = 3;

        for (int attempt = 1; attempt <= maxAttempts; attempt++)
        {
            Stopwatch sw = Stopwatch.StartNew();
            bool success = false;
            int result = 0;
            Exception? error = null;

            try
            {
                Task<int> workTask = Task.Run(() => _executor.Execute(job));
                bool completed = false;

                try
                {
                    completed = workTask.Wait(_timeoutMs);// zavrsio za manje od 2 s ->true, za vise od 2 sec ->false
                }
                catch (AggregateException ae)
                {
                    error = ae.InnerException ?? ae;
                    completed = true;
                }

                sw.Stop();

                if (error == null && !completed)
                {
                    error = new TimeoutException($"Job exceeded {_timeoutMs}ms limit");
                }
                else if (error == null)
                {
                    result = workTask.Result;
                    success = true;
                }
            }
            catch (Exception ex)
            {
                sw.Stop();
                error = ex;
            }

            if (success) // ako je uspesno upisi statistiku
            {
                lock (_statsLock)
                {
                    _completedStats.Add(new JobStats
                    {
                        JobId = job.Id,
                        Type = job.Type,
                        ExecutionTimeMs = sw.Elapsed.TotalMilliseconds,
                        Success = true,
                        CompletedAt = DateTime.Now
                    });
                }

                JobCompleted?.Invoke(job.Id, result, sw.Elapsed.TotalMilliseconds, job.Type);

                lock (_queueLock)
                {
                    if (_tcsMap.TryGetValue(job.Id, out var tcs))
                        tcs.TrySetResult(result);
                }
                return;
            }

            JobFailed?.Invoke(job.Id, error?.Message ?? "Unknown error", attempt, job.Type); //ako neko jeste pretplacen pozovi handlere

            if (attempt == maxAttempts)
            {
                Task.Run(() => WriteLog("ABORT", job.Id, "-"));

                lock (_statsLock)
                {
                    _completedStats.Add(new JobStats
                    {
                        JobId = job.Id,
                        Type = job.Type,
                        ExecutionTimeMs = 0,
                        Success = false,
                        CompletedAt = DateTime.Now
                    });
                }

                lock (_queueLock)  //vraca exception umesto rezultata
                {
                    if (_tcsMap.TryGetValue(job.Id, out var tcs)) 
                        tcs.TrySetException(error ?? new Exception("Job aborted after max retries"));
                }
            }
        }
    }

    private void ReportLoop() // na svaki minut pisi novi report
    {
        while (_isRunning)
        {
            Thread.Sleep(60000);
            if (_isRunning)
            {
                try
                {
                    GenerateReport();
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[ERROR] Report generation failed: {ex.Message}");
                }
            }
        }
    }

    public void GenerateReport()
    {
        List<JobStats> stats;
        lock (_statsLock)
        {
            stats = new List<JobStats>(_completedStats);
        }

        var reportData = from stat in stats
                         group stat by stat.Type into g
                         orderby g.Key
                         select new
                         {
                             Type = g.Key,
                             CompletedCount = (from s in g where s.Success select s).Count(),
                             AvgTimeMs = (from s in g where s.Success select s.ExecutionTimeMs)
                                          .DefaultIfEmpty(0).Average(),
                             FailedCount = (from s in g where !s.Success select s).Count()
                         };

        XElement reportElement = new XElement("Report",
            new XAttribute("GeneratedAt", DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss")));

        foreach (var r in reportData)
        {
            reportElement.Add(new XElement("JobType",
                new XAttribute("Type", r.Type.ToString()),
                new XElement("CompletedCount", r.CompletedCount),
                new XElement("AvgTimeMs", r.AvgTimeMs.ToString("F2")),
                new XElement("FailedCount", r.FailedCount)));
        }

        int index;
        lock (_reportLock)
        {
            index = _reportCounter % 10;
            _reportCounter++;
        }

        string fileName = Path.Combine(OutputDir, $"report_{index}.xml");
        reportElement.Save(fileName);
        Console.WriteLine($"[REPORT] Generated: {fileName}");
    }

    public static void WriteLog(string status, Guid jobId, string result, string? logFile = null)
    {
        try
        {
            string targetFile = logFile ?? LogFile;
            string line = $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss}] [{status}] {jobId}, {result}";
            lock (_logLock)
            {
                File.AppendAllText(targetFile, line + Environment.NewLine);
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[ERROR] Failed to write log: {ex.Message}");
        }
    }
}
