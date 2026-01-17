using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;

namespace AsyncAwait;
public class MyTask
{
    private Exception? _exception;
    private Action? _continuation;
    private ExecutionContext? _executionContext;

    public struct Awaiter(MyTask t) : INotifyCompletion
    {
        public readonly Awaiter GetAwaiter() => this;
        public readonly bool IsCompleted => t.IsCompleted;
        public readonly void OnCompleted(Action continuation) => t.ContinueWith(continuation);
        public readonly void GetResult() => t.Wait();
    }


    private bool _isCompleted;
    public bool IsCompleted
    {
        get
        {
            lock (this)
            {
                return _isCompleted;
            }
        }
    }


    //----- Methods -----//

    public Awaiter GetAwaiter() => new(this);

    //- - - - - - - - - -//

    public void SetResult() => Complete(null);

    //- - - - - - - - - -//

    public void SetException(Exception ex) => Complete(ex);

    //- - - - - - - - - -//

    private void Complete(Exception? exception)
    {
        lock (this)
        {
            if (_isCompleted)
                throw new InvalidOperationException("Task is already completed.");

            _isCompleted = true;
            _exception = exception;

            if (_continuation is not null)
            {
                MyThreadPool.QueueUserWorkItem(() =>
                {
                    if (_executionContext is not null)
                    {
                        ExecutionContext.Run(
                            _executionContext,
                            state => ((Action)state!).Invoke(), //Definitely not null because QueueUserWorkItem only allows non-null actions.
                            _continuation);
                    }
                    else
                    {
                        _continuation();
                    }
                });
            }
        }
    }

    //- - - - - - - - - -//

    public void Wait()
    {
        ManualResetEventSlim? waitHandle = null;
        lock (this)
        {
            if (!_isCompleted)
            {
                waitHandle = new ManualResetEventSlim(false);
                ContinueWith(() =>
                {
                    waitHandle.Set();
                }); //This is overwriting any existing continuation, in a real implementation you would need to handle multiple continuations in a List. This is a simplification for demonstration purposes.
            }
        }


        //If the task was not completed, we will have created a wait handle and continuation.
        //If it was already completed, waitHandle will be null and we skip waiting.
        waitHandle?.Wait();

        if (_exception is not null)
            ExceptionDispatchInfo.Throw(_exception); //Rethrow preserving stack trace.
    }

    //- - - - - - - - - -//

    //public MyTask ContinueWith(Action continuation)
    //{
    //    MyTask myTask = new();

    //    lock (this)
    //    {
    //        if (_isCompleted)
    //        {
    //            //If task is already completed, run the continuation immediately.
    //            MyThreadPool.QueueUserWorkItem(continuation);
    //        }
    //        else
    //        {
    //            //Otherwise, store the continuation to be called upon completion, and capture the execution context for use when running the continuation.
    //            _continuation = continuation;
    //            _executionContext = ExecutionContext.Capture();
    //        }
    //    }

    //    return myTask;
    //}

    public MyTask ContinueWith(Action continuation)
    {
        MyTask myTask = new();
        void captureContinuationCallback()
        {
            try
            {
                continuation();
                myTask.SetResult();
            }
            catch (Exception ex)
            {
                myTask.SetException(ex);
            }
        }

        lock (this)
        {
            if (_isCompleted)
            {
                //If task is already completed, run the continuation immediately.
                MyThreadPool.QueueUserWorkItem(captureContinuationCallback);
            }
            else
            {
                //Otherwise, store the continuation to be called upon completion, and capture the execution context for use when running the continuation.
                _continuation = captureContinuationCallback;
                _executionContext = ExecutionContext.Capture();
            }
        }

        return myTask;
    }

    //- - - - - - - - - -//
    public MyTask ContinueWith(Func<MyTask> continuation)
    {
        MyTask myTask = new();
        void captureContinuationCallback()
        {
            try
            {
                MyTask continuedTask = continuation();
                continuedTask.ContinueWith(() =>
                {
                    if (continuedTask._exception is not null)
                        myTask.SetException(continuedTask._exception);
                    else
                        myTask.SetResult();
                });
            }
            catch (Exception ex)
            {
                myTask.SetException(ex);
            }
        }

        lock (this)
        {
            if (_isCompleted)
            {
                //If task is already completed, run the continuation immediately.
                MyThreadPool.QueueUserWorkItem(captureContinuationCallback);
            }
            else
            {
                //Otherwise, store the continuation to be called upon completion, and capture the execution context for use when running the continuation.
                _continuation = captureContinuationCallback;
                _executionContext = ExecutionContext.Capture();
            }
        }

        return myTask;
    }

    //- - - - - - - - - -//

    public static MyTask Run(Action action)
    {
        MyTask myTask = new();
        try
        {
            MyThreadPool.QueueUserWorkItem(() =>
            {
                try
                {
                    action();
                }
                catch (Exception ex)
                {
                    myTask.SetException(ex);
                    return;
                }
                myTask.SetResult();//If we reach here, action completed successfully. Trigger SetResult.
            });
        }
        catch (Exception ex)
        {
            myTask.SetException(ex);
        }

        return myTask;

    }

    //- - - - - - - - - -//


    public static MyTask WhenAll(IEnumerable<MyTask> tasks)
    {
        MyTask myTask = new();
        if (!tasks.Any())
        {
            myTask.SetResult();
            return myTask;
        }

        int remaining = tasks.Count();
        void continuation()
        {
            //Count down the remaining tasks every time one completes.
            //Interlocked .Decrement is thread-safe for decrementing the shared 'remaining' variable across multiple threads.
            if (Interlocked.Decrement(ref remaining) == 0)
            {
                // TODO: handle exceptions from individual tasks.
                myTask.SetResult();
            }
        }

        //Each task will continue with the Decrement Logic that can decrement the ONE shared variable over many threads.
        //When the last one decrements, it causes the 'if' to be true and will call SetResult => Complete on the returned MyTask.
        foreach (var task in tasks)
        {
            task.ContinueWith(continuation);
        }

        return myTask;
    }

    //- - - - - - - - - -//

    public static MyTask Delay(int millisecondsDelay)
    {
        MyTask myTask = new();
        // Keep a reference to the timer so it isn't garbage collected before it fires.
        Timer? timer = null;
        timer = new Timer(_ =>
        {
            // Dispose the timer in the callback to clean up resources.
            timer!.Dispose();
            myTask.SetResult();
        }, null, millisecondsDelay, Timeout.Infinite);

        return myTask;
    }

    //- - - - - - - - - -//

    public static MyTask Iterate(IEnumerable<MyTask> tasks)
    {
        MyTask myTask = new();
        IEnumerator<MyTask> enumerator = tasks.GetEnumerator();
        void MoveNext()
        {
            try
            {
                if (enumerator.MoveNext())
                {
                    MyTask nextTask = enumerator.Current;
                    nextTask.ContinueWith(MoveNext);
                    return;
                }
            }
            catch (Exception ex)
            {
                myTask.SetException(ex);
                return;
            }
            myTask.SetResult();
        }
        MoveNext();
        return myTask;
    }

}//Cls
