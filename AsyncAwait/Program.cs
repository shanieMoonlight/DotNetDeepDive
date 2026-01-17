using AsyncAwait;

Console.WriteLine("Hello, Async Await!");


//Console.WriteLine("Without threadpool:\r\nPress Enter to continue!");
//Console.ReadLine();
//for (int i = 0; i < 1000; i++)
//{
//    Console.WriteLine(i);
//}

await MyTask.Delay(5000)
    .ContinueWith(() =>
{
    Console.WriteLine("'The waiting is the hardest part.' (Tom Petty)");
});

Console.WriteLine("Hello, Before Delay!");
MyTask.Delay(2000)
    .ContinueWith(() =>
    {
        Console.WriteLine("Delay completed");
        return MyTask.Delay(1000)
            .ContinueWith(() =>
            {
                Console.WriteLine("...Second Delay completed");
                return MyTask.Delay(1000)
                   .ContinueWith(() =>
                   {
                       Console.WriteLine("...Third Delay completed");
                   });
            });

    })
    .Wait();

//var tsk = Task.Run(() => Console.WriteLine("Task running"));

IEnumerable<int> numbers = Enumerable.Range(1, 2);
var myTasks = numbers.Select(number =>
    MyTask.Delay(500).ContinueWith(() => Console.WriteLine($"Processed number: {number}"))
);
MyTask.Iterate(myTasks).Wait();






Console.WriteLine("With threadpool:\r\nPress Enter to continue!");
//Console.Clear();
//Console.ReadLine();
AsyncLocal<int> myAsyncLocal = new();
List<MyTask> tasks = [];
for (int i = 0; i < 10; i++)
{
    myAsyncLocal.Value = i;
    var task = MyTask.Run(() =>
    {
        //Most of the time, the output will be jumbled, because multiple threads are writing to the console simultaneously.
        //But most of the i's  will be 1000, because the main thread will finish the loop before the thread pool threads get a chance to run.
        Console.WriteLine($"captured: {myAsyncLocal.Value}, i: {i}");
        Thread.Sleep(100);

    });
    tasks.Add(task);
}

//foreach (var task in tasks)
//{
//    task.Wait();
//}


MyTask.WhenAll(tasks).Wait();

Console.WriteLine("Finished waiting for all tasks.");


Console.ReadLine();

