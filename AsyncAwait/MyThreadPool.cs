using System.Collections.Concurrent;

namespace AsyncAwait;
public class MyThreadPool
{
    /// <summary>
    /// All the threads in the pool will take work items from this collection.
    /// When there are no work items, they will block waiting for new items to arrive.
    /// </summary>
    private static readonly BlockingCollection<(Action, ExecutionContext?)> _workItems = [];

    public static void QueueUserWorkItem(Action action)
    {
        _workItems.Add((action, ExecutionContext.Capture()));
    }


    static MyThreadPool()
    {
        //Start worker threads
        for (int i = 0; i < Environment.ProcessorCount; i++)
        {
            Thread trd = new(() =>
            {
                while (true)
                {
                    //Take will block when there are no work items.
                    (Action workItem, ExecutionContext? context) = _workItems.Take();
                    if (context != null)
                    {
                        ExecutionContext.Run(
                            context,
                            state => ((Action)state!).Invoke(), //Definitely not null because QueueUserWorkItem only allows non-null actions, and the 3rd parameter is the action.
                            workItem);
                    }
                    else
                    {
                        workItem();
                    }
                }
            })
            {
                IsBackground = true //So they don't keep the process alive after the main thread exits.
            };

            trd.Start();
        }
    }



}//Cls
