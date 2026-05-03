import asyncio 
import time 

def sync_function(test_param: str) -> str: 
    print("this is a synchronous function")
    time.sleep(1) 
    return f"Sync results {test_param}"

async def async_function(test_param: str) -> str:
    print("this is a asynchronous function")
    await asyncio.sleep(1)
    return f"Async results {test_param}"

async def main() -> None:
    # result_sync = sync_function("test")
    # print(result_sync)
    #-------------------------------------------------------------
    # awaitable are object that implement a special method __await__ method under the hood . Synchronous code doesn't have it (e.g time.sleep does not have it)
    # it needs to be used with async keyword 

    # loop = asyncio.get_running_loop()
    # future = loop.create_future()
    # print(f"Empty future {future}")

    # future.set_result("Future Result : Test")

    # when await something , you are telling the event loop to pause execution of current function and yield control back to event loop 
    # which can run another task and it will remain suspended until the awaitable completes
    # 3 types of awaitable 
    # 1. coroutines 
    # 2. Tasks - wrapper around coroutine which are scheduled in the event loop 
    # 3. Futures - low level - like Promises in JS - not used much

    
    # future_result = await future
    # print(f"{future_result}")
    #---------------------------------------------------------------
    
    coroutine_obj = async_function("test")
    print(coroutine_obj)

    coroutine_result = await coroutine_obj 
    print(coroutine_result) 


if __name__ == "__main__":
    asyncio.run(main())