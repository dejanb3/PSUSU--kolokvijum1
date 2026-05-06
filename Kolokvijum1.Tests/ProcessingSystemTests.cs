using Kolokvijum1;
using Moq;

namespace Kolokvijum1.Tests;

[Collection("NonParallel")]
public class ProcessingSystemTests
{
    [Fact]
    public void Submit_ValidJob_ReturnsNonNullHandle()// lazni objekat koji implementira IJobExecutor
    {
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();    // kad bude pozvana metoda execute sa bilo kojim jobom vrati 0
        mockExecutor.Setup(e => e.Execute(It.IsAny<Job>())).Returns(0);
        var system = new ProcessingSystem(1, 100, mockExecutor.Object); //dobiaj objekat iz mocka - on ga vidi kao normalan ijobexecutor
        var job = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:50", Priority = 1 };

        // Act
        var handle = system.Submit(job, out _); // submita job , dobija handle

        // Assert
        Assert.NotNull(handle);
        Assert.Equal(job.Id, handle.Id);
        Assert.NotNull(handle.Result);

        system.Stop();
    }

    [Fact]
    public void Submit_WhenQueueFull_ReturnsNullWithQueueFullReason()  //red pun ->sl submit vraca null
    {
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();
        var system = new ProcessingSystem(0, 2, mockExecutor.Object); // 0 workers -da ne krene da se obradjuje pa se isprazni, 2-> velician reda

        // Act
        system.Submit(new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:50", Priority = 1 }, out _);
        system.Submit(new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:50", Priority = 1 }, out _);
        var rejectedHandle = system.Submit(new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:50", Priority = 1 }, out string? reason);

        // Assert
        Assert.Null(rejectedHandle);
        Assert.Equal("queue full", reason);

        system.Stop();
    }

    [Fact]
    public void Submit_DuplicateId_ReturnsNullWithDuplicateReason() //submit istog joba (isti id) dva puta
    {
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();
        var system = new ProcessingSystem(0, 100, mockExecutor.Object);
        var job = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:50", Priority = 1 };

        // Act
        system.Submit(job, out _);
        var secondHandle = system.Submit(job, out string? reason); //vratice null

        // Assert
        Assert.Null(secondHandle);
        Assert.Equal("duplicate ID", reason);

        system.Stop();
    }

    [Fact]
    public async Task Submit_ValidJob_CompletesWithCorrectResult()
    {
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();
        mockExecutor.Setup(e => e.Execute(It.IsAny<Job>())).Returns(42);
        var system = new ProcessingSystem(1, 100, mockExecutor.Object, 1000);
        var job = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:10", Priority = 1 };

        // Act
        var handle = system.Submit(job, out _);
        int result = await handle!.Result;//stvarno cekada job zavrsi,  ! -sigurno nije null

        // Assert
        Assert.Equal(42, result);
        mockExecutor.Verify(e => e.Execute(It.IsAny<Job>()), Times.Once);

        system.Stop();
    }

    [Fact]
    public async Task Submit_ValidJob_FiresJobCompletedEvent()// kada je jov uspesno zavrsen -> event JobCompletede se aktivira
    {
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();
        mockExecutor.Setup(e => e.Execute(It.IsAny<Job>())).Returns(99);
        var system = new ProcessingSystem(1, 100, mockExecutor.Object, 1000);
        var job = new Job { Id = Guid.NewGuid(), Type = JobType.Prime, Payload = "numbers:10,threads:1", Priority = 2 };

        bool eventFired = false;
        Guid firedJobId = Guid.Empty;
        system.JobCompleted += (jobId, result, timeMs, type) =>// subscrajbuje se na event i lambda postavi flagove
        {
            eventFired = true;
            firedJobId = jobId;
        };

        // Act
        var handle = system.Submit(job, out _);
        await handle!.Result;

        // Assert
        Assert.True(eventFired);
        Assert.Equal(job.Id, firedJobId);

        system.Stop();
    }

    [Fact]
    public async Task Submit_TimingOutJob_FiresJobFailedEvent() //job predje time out, job failed X3 pa abort
    {
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();
        mockExecutor.Setup(e => e.Execute(It.IsAny<Job>())).Returns(() =>// kad se pzoove execute sa bilo kojim jobom 
        {
            Thread.Sleep(500); 
            return 0;
        });
        var system = new ProcessingSystem(1, 100, mockExecutor.Object, 200); //timeout 200ms -> manji od sleep -sigurno fail
        var job = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:500", Priority = 1 };

        int failCount = 0;
        system.JobFailed += (jobId, reason, attempt, type) => { failCount++; };

        // Act
        var handle = system.Submit(job, out _);
        try { await handle!.Result; } catch { }

        // Assert
        Assert.Equal(3, failCount);

        system.Stop();
    }

    [Fact]
    public async Task Submit_JobThrowsException_RetriesAndAborts()//Kada Job baca exception, sistem pokusava 3 puta, svaki put okida JobFailed event, pa abort
    {                                                              // u proslom timeout , ovde exception untar execute
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();
        mockExecutor.Setup(e => e.Execute(It.IsAny<Job>())).Throws(new InvalidOperationException("Simulated failure"));
        var system = new ProcessingSystem(1, 100, mockExecutor.Object, 1000);
        var job = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:10", Priority = 1 };

        int failCount = 0;
        system.JobFailed += (jobId, reason, attempt, type) => { failCount++; };

        // Act
        var handle = system.Submit(job, out _);
        try { await handle!.Result; } catch { }

        // Assert
        Assert.Equal(3, failCount);
        mockExecutor.Verify(e => e.Execute(It.IsAny<Job>()), Times.Exactly(3));

        system.Stop();
    }

    [Fact]
    public void GetJob_ExistingId_ReturnsCorrectJob()//Kada submitujem Job i pitam sistem za njega po id-ju, dobijem tacan job nazad
    {
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();
        var system = new ProcessingSystem(0, 100, mockExecutor.Object);
        var job = new Job { Id = Guid.NewGuid(), Type = JobType.Prime, Payload = "numbers:10,threads:1", Priority = 3 };

        // Act
        system.Submit(job, out _);
        var found = system.GetJob(job.Id);

        // Assert
        Assert.NotNull(found);
        Assert.Equal(job.Id, found!.Id);
        Assert.Equal(JobType.Prime, found.Type);

        system.Stop();
    }

    [Fact]
    public void GetJob_NonExistingId_ReturnsNull()//akotrazim job po id koji ne postoji daj null
    {
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();
        var system = new ProcessingSystem(0, 100, mockExecutor.Object);

        // Act
        var found = system.GetJob(Guid.NewGuid());

        // Assert
        Assert.Null(found);

        system.Stop();
    }

    [Fact]
    public void GetTopJobs_ReturnsHighestPriorityFirst()//jobovi sortirani po prioritetu , 1 najveci
    {
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();
        var system = new ProcessingSystem(0, 100, mockExecutor.Object); // 0 workers
        var job1 = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:50", Priority = 3 };
        var job2 = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:50", Priority = 1 };
        var job3 = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:50", Priority = 2 };

        // Act
        system.Submit(job1, out _);
        system.Submit(job2, out _);
        system.Submit(job3, out _);
        var top2 = system.GetTopJobs(2).ToList(); //sortira

        // Assert
        Assert.Equal(2, top2.Count);
        Assert.Equal(1, top2[0].Priority);
        Assert.Equal(2, top2[1].Priority);

        system.Stop();
    }

    [Fact]
    public void GetTopJobs_RequestMoreThanAvailable_ReturnsAll()//ako trazi vise nego sto iam vrati sve koji imaju
    {
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();
        var system = new ProcessingSystem(0, 100, mockExecutor.Object);
        system.Submit(new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:50", Priority = 1 }, out _);
        system.Submit(new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:50", Priority = 2 }, out _);

        // Act
        var top10 = system.GetTopJobs(10).ToList();

        // Assert
        Assert.Equal(2, top10.Count);

        system.Stop();
    }

    [Fact]
    public void DefaultJobExecutor_Prime_ReturnsCorrectCount()//DefaultJobExecutor za prime job sa limitom vraca broj prime brojeva do limita
    {
        // Arrange
        var executor = new DefaultJobExecutor();
        var job = new Job { Id = Guid.NewGuid(), Type = JobType.Prime, Payload = "numbers:10,threads:1", Priority = 1 };

        // Act
        int result = executor.Execute(job);

        // Assert — prime do 10: 2, 3, 5, 7 = 4
        Assert.Equal(4, result);
    }

    [Fact]
    public void DefaultJobExecutor_Prime_MultipleThreads_SameResult()//isti Prime Job sa 1 threadom i sa 4 threada daje isti rezultat. test da paralelizacije ne kvari rez
    {
        // Arrange
        var executor = new DefaultJobExecutor();
        var job1 = new Job { Id = Guid.NewGuid(), Type = JobType.Prime, Payload = "numbers:100,threads:1", Priority = 1 };
        var job2 = new Job { Id = Guid.NewGuid(), Type = JobType.Prime, Payload = "numbers:100,threads:4", Priority = 1 };

        // Act
        int result1 = executor.Execute(job1);
        int result2 = executor.Execute(job2);

        // Assert 
        Assert.Equal(result1, result2); // oba treab da nadju 25 prime brojeva do 100
    }

    [Fact]
    public void DefaultJobExecutor_IO_ReturnsInRange()//IO job vraca broj izmedju 0 i 100
    {
        // Arrange
        var executor = new DefaultJobExecutor();
        var job = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:50", Priority = 1 };

        // Act
        int result = executor.Execute(job);

        // Assert
        Assert.InRange(result, 0, 100);
    }

    [Fact]
    public void GenerateReport_AfterCompletedJob_CreatesXmlFile()//nakon sto job zavrsi ,generate report kreira xml fajl
    {
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();
        mockExecutor.Setup(e => e.Execute(It.IsAny<Job>())).Returns(5);
        var system = new ProcessingSystem(1, 100, mockExecutor.Object, 1000);
        var job = new Job { Id = Guid.NewGuid(), Type = JobType.Prime, Payload = "numbers:10,threads:1", Priority = 1 };

        system.Submit(job, out _);
        Thread.Sleep(500);

        // Act
        system.GenerateReport();

        // Assert
        string expectedFile = Path.Combine(ProcessingSystem.OutputDir, "report_0.xml");
        Assert.True(File.Exists(expectedFile));
        string content = File.ReadAllText(expectedFile);
        Assert.Contains("Report", content);

        // Cleanup
        if (File.Exists(expectedFile)) File.Delete(expectedFile);

        system.Stop();
    }

    [Fact]
    public void WriteLog_AppendsEntryToFile() //write log kreira fajl i upisuje
    {
        // Arrange
        string testLogFile = "test_log_writetest.log";
        if (File.Exists(testLogFile)) File.Delete(testLogFile);
        Guid jobId = Guid.NewGuid();

        // Act
        ProcessingSystem.WriteLog("COMPLETED", jobId, "42", testLogFile);

        // Assert
        Assert.True(File.Exists(testLogFile));
        string content = File.ReadAllText(testLogFile);
        Assert.Contains("COMPLETED", content);
        Assert.Contains(jobId.ToString(), content);
        Assert.Contains("42", content);

        
        File.Delete(testLogFile);
    }

    [Fact]
    public async Task Submit_MultiplePriorityJobs_ProcessedInOrder()// jobovi se izvrsavaju po prioritetu
    {
        // Arrange
        var mockExecutor = new Mock<IJobExecutor>();
        var processedOrder = new List<int>();
        var lockObj = new object();

        mockExecutor.Setup(e => e.Execute(It.IsAny<Job>())).Returns((Job j) =>
        {
            lock (lockObj) { processedOrder.Add(j.Priority); }
            return j.Priority;
        });

        var system = new ProcessingSystem(1, 100, mockExecutor.Object, 1000);

        var job3 = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:10", Priority = 3 };
        var job1 = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:10", Priority = 1 };
        var job2 = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:10", Priority = 2 };

        // Act 
        var h3 = system.Submit(job3, out _);
        var h1 = system.Submit(job1, out _);
        var h2 = system.Submit(job2, out _);

        await Task.WhenAll(h3!.Result, h1!.Result, h2!.Result);

        // Assert
        Assert.Equal(1, await h1.Result);
        Assert.Equal(2, await h2.Result);
        Assert.Equal(3, await h3.Result);

        system.Stop();
    }
}
