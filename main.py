import multiprocessing as mp
from argparse import ArgumentParser
from typing import Optional
import logging
import datetime as dt
import time
from cProfile import Profile

logging.basicConfig(level=logging.INFO)

class Accumulator:

    def __init__(self):
        
        self.data = {}
        self.n = 0
        
        return
        
    def update(self, station: str, measurement: str) -> None:
        
        # measurement = float(measurement)
    
        try:
            measurement = float(measurement)
        except:
            logging.info(f"Got this as measurement: {measurement}")
    
        if self.data.get(station, None):
            
            n_, min_, max_, sum_ = self.data[station]
            
            self.data[station] = (n_ + 1, min(measurement, min_), max(measurement, max_), sum_ + measurement)
            # self.data[station] = (
            #     n_ + 1, 
            #     measurement if measurement < min_ else min_, 
            #     measurement if measurement > max_ else max_, 
            #     sum_ + measurement
            #     )
            
        else:
        
            self.data[station] = (1, measurement, measurement, measurement)
            
        self.n += 1
            
        return 
        
    def get(self, station: str) -> Optional[float]:
    
        return self.data.get(station, None)
        
    def __add__(self, other):
        
        self.n += other.n
    
        for s in other.data.keys():
            
            n_other, min_other, max_other, sum_other = other.data[s]
            
            if self.data.get(s, None):
            
                n_, min_, max_, sum_ = self.data[s]
                
                self.data[s] = (n_ + n_other, min(min_other, min_), max(max_other, max_), sum_ + sum_other)
                
            else:
            
                self.data[s] = (n_other, min_other, max_other, sum_other)
            
        return self
    
    def print(self):
        
        print(f"Number of rows: {self.n}")
        
        for s in self.data:
            
            d = self.data[s]
            
            print(f"[{s}] {d[1]} / {d[2]} / {d[3]/d[0]}")
            
        
def read_file(path: str, queue: mp.Queue) -> None:

    with open(path, "r") as f:
    
        for i, line in enumerate(f):
            
            try:
                
                queue.put(line.strip().split(";"))
                
            except:
                
                logging.error(f"File reading ended with {i+1} lines.")
                
                break
            
            if (i + 1) % 100000 == 0:
            
                logging.info(f"{i+1} rows put in queue. Current queue size: {queue.qsize()}")
            
    # queue.close()
            
    return
    
def task(queue: mp.Queue, proc_id: int, results: dict) -> Accumulator:

    acc = Accumulator()
    
    while True:
    
        try:
            data = queue.get(block=True, timeout=1)
            
        except:
            
            logging.error(f"[Worker {proc_id}] No more rows.")
            
            break
    
        acc.update(data[0], data[1])
        
    results[proc_id] = acc
    
    logging.info(f"Task {proc_id} complete. {acc.n} rows processed.")
    
    return

def task_pool(queue: mp.Queue, proc_id: int) -> Accumulator:

    acc = Accumulator()
    
    while True:
    
        try:
            data = queue.get(block=True, timeout=5)
            
        except:
            
            logging.error(f"[Worker {proc_id}] No more rows.")
            
            break
    
        acc.update(data[0], data[1])
    
    logging.info(f"Task {proc_id} complete. {acc.n} rows processed.")
    
    return acc
        
        
if __name__ == "__main__":
    
    with Profile() as profile:
    
        start = dt.datetime.now()
        
        mp.set_start_method("spawn")
        
        manager = mp.Manager()
        results = manager.dict()
        # result_arr = manager.Array()
        q = mp.Manager().Queue(maxsize=1000000)
        
        fpath = "./1brc/measurements_1mil.txt"
        n_processors = 15
        
        read_file_process = mp.Process(target = read_file, kwargs = {"path": fpath, "queue": q})
        
        read_file_process.start()
        
        time.sleep(2)
        
        # see here for call back: https://stackoverflow.com/questions/8533318/multiprocessing-pool-when-to-use-apply-apply-async-or-map
        
        with mp.Pool(processes = n_processors) as pool:
        
            results = [pool.apply_async(task_pool, args=(q, _)) for _ in range(n_processors)]
            
            for r in results:
                
                r.wait()
                
        print([_.get() for _ in results])
            
        # task_processes = []
        
        # for i in range(n_processors):
        
        #     p_ = mp.Process(target=task, args=(q, i, results))
            
        #     p_.start()
            
        #     task_processes.append(p_)
        
        # print(f"Stage 1: {dt.datetime.now() - start}")
        
        # for p_ in task_processes:
            
        #     p_.join()
            
        # print(f"Stage 2: {dt.datetime.now() - start}")
        
        # final_result = Accumulator()
        
        # for i, a in results.items():
        
        #     final_result += a
        
        # print(f"Stage 3: {dt.datetime.now() - start}")
        
        # read_file_process.join()
        
        duration = dt.datetime.now() - start
        
        # final_result.print()
        
        print(f"Time taken: {duration}")
        
        # profile.print_stats()



