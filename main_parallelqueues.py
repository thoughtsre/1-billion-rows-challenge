import os
import mmap
import math
import datetime as dt
from typing import Optional, List
import logging
import multiprocessing as mp
import itertools as it

logging.basicConfig(level=logging.INFO)


# ==============================================================================
# Accummulator class to collate results
# ==============================================================================
class Accumulator:

    def __init__(self):
        
        self.data = {}
        self.n = 0
        
        return
        
    def update(self, station: str, measurement: str) -> None:
    
        try:
            measurement = float(measurement)
        except:
            logging.info(f"Got this as measurement: {measurement}")
    
        if self.data.get(station, None):
            
            n_, min_, max_, sum_ = self.data[station]
            
            self.data[station] = (n_ + 1, min(measurement, min_), max(measurement, max_), sum_ + measurement)
            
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
        
        for s in self.data:
            
            d = self.data[s]
            
            print(f"[{s}] {d[1]} / {d[2]} / {round(d[3]/d[0], 2)}")  
            
        print(f"Number of rows processed: {self.n}")    

# ==============================================================================
# Key Functions
# ==============================================================================
def read_file(path: str, queues: List[mp.Queue]) -> None:
    
    q_cycle = it.cycle(queues)
    
    max_retries = len(queues)

    with open(path, "r") as f:
    
        for i, line in enumerate(f):
            
            retries = 0
            
            while True:
                
                q_ = next(q_cycle)
                
                try:
                    
                    q_.put(line.strip().split(";"))
                    
                except:
                    
                    retries += 1
                    
                    if retries > max_retries:
                        
                        break
                    
                    else:
                        
                        pass
                    
                else:
                    break
                
            if (i + 1) % 100000 == 0:
                
                logging.info("Queue sizes: " + "/".join([str(_.qsize()) for _ in all_queues]))
                
    for q in all_queues:
        
        q.close()
            
    return     

def task_pool(queue: mp.Queue) -> Accumulator:

    acc = Accumulator()
    
    while True:
    
        try:
            data = queue.get(block=True, timeout=5)
            
        except:
            
            logging.error(f"No more rows. {acc.n}")
            
            break
    
        acc.update(data[0], data[1])
        
    
    return acc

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
        
if __name__ == "__main__":
    
    start = dt.datetime.now()
    
    fpath = "./1brc/measurements_1mil.txt"
    
    n_cpus = mp.cpu_count()
    
    n_workers = n_cpus - 1
    
    results = mp.Manager().dict()
    
    all_queues = [mp.Queue(maxsize=100000) for _ in range(n_workers)]
    
    read_file_process = mp.Process(target=read_file, args=(fpath, all_queues,))
    
    read_file_process.start()
    
    all_procs = []
    
    for proc_id, q in enumerate(all_queues):
        
        p_ = mp.Process(target=task, kwargs={"queue": q, "proc_id": proc_id, "results": results})
        p_.start()
        all_procs.append(p_)
        
    for _ in all_procs:
        
        _.join()
            
    final_result = Accumulator()
    
    for proc_id, acc in results.items():
        
        final_result += acc
        
    final_result.print()
    print(f"Time take: {dt.datetime.now() - start}")
    read_file_process.join()
    
    
    
