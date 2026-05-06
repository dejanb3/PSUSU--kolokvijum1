namespace Kolokvijum1;

public class DefaultJobExecutor : IJobExecutor
{
    private static readonly Random _random = new Random();
    private static readonly object _randomLock = new object();

    public int Execute(Job job) //implmenetiramo metodu iz interfejsa
    {
        if (job.Type == JobType.Prime)
            return CountPrimes(job.Payload);
        return SimulateIO(job.Payload);
    }

    private int CountPrimes(string payload)
    {
        string[] parts = payload.Split(','); //razdeljuje string po zarezu i vraca niz: parts[0] = "numbers:5000" ,parts[1] = "threads:4",  
        int limit = int.Parse(parts[0].Split(':')[1].Replace("_", "")); //Split(':') = ["numbers", "5000"]
        //int threadCount = int.Parse(parts[1].Split(':')[1].Replace("_", ""));
        int threadCount = Math.Clamp(int.Parse(parts[1].Split(':')[1].Replace("_", "")), 1, 8);
        threadCount = Math.Max(1, Math.Min(8, threadCount)); //granicava broj threadova na interval 1 do 8

        if (limit < 2) // 2 najmanji prost broj , ako je amnej od 2 nema prostih brojeva
            return 0;

        int count = 0; // ukpno prostih
        object countLock = new object();
        int chunkSize = Math.Max(1, (limit - 1) / threadCount); // svaki thread  limit/ br niti
        Thread[] threads = new Thread[threadCount];

        for (int t = 0; t < threadCount; t++)
        {
            int localT = t;
            int start = localT * chunkSize + 2; // prvi threa pocinje od 2, onda sledeci 2* chunk
            int end = (localT == threadCount - 1) ? limit : Math.Min(limit, (localT + 1) * chunkSize + 1);// provera jel poslednja nit , ako jeste nek ide do limit, ako nije racunaj standarni kraj njenog bloka

            threads[localT] = new Thread(() =>  // nit prolazi kroz svoj opseg i broji prime brojeve
            {
                int localCount = 0;
                for (int n = start; n <= end; n++)
                {
                    if (IsPrime(n))
                        localCount++;
                }
                lock (countLock)
                {
                    count += localCount;  // saberi ih sve
                }
            });
            threads[localT].Start();
        }

        foreach (Thread t in threads)
            t.Join();

        return count;
    }

    private bool IsPrime(int n) //algoritam za proveru prie brojeva
    {
        if (n < 2) return false;
        if (n == 2) return true;
        if (n % 2 == 0) return false;
        for (int i = 3; i * i <= n; i += 2)
        {
            if (n % i == 0) return false;
        }
        return true;
    }

    private int SimulateIO(string payload)
    {
        int delay = int.Parse(payload.Split(':')[1].Replace("_", ""));
        Thread.Sleep(delay); // simuliram cekanje 
        lock (_randomLock) // radnom - shared imedju tredova
        {
            return _random.Next(0, 101); // random 0 -100
        }
    }
}
