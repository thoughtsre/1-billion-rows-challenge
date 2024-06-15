import datetime as dt
from typing import Optional, List
import logging
import multiprocessing as mp
import itertools as it
import argparse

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
        """Update data with latest measurement."""
    
        try:
            # cast measurement as a float
            measurement = float(measurement)
        except:
            logging.info(f"Got this as measurement: {measurement}")
    
        if station in self.data:
            
            # if we already have the station in our data, we will just update
            # the results
            
            _cur_result = self.data[station]
            
            _cur_result[0] += 1
            _cur_result[1] = min(measurement, _cur_result[1])
            _cur_result[2] = max(measurement, _cur_result[2])
            _cur_result[3] += measurement
            
        else:
            
            # if we don't already have the station, then we will create a new key
        
            self.data[station] = [1, measurement, measurement, measurement]
        
        # update the total rows    
        self.n += 1
            
        return 
        
    def get(self, station: str) -> Optional[float]:
    
        return self.data.get(station, None)
        
    def __add__(self, other):
        
        self.n += other.n
    
        for s in other.data.keys():
            
            _other_res = other.data[s]
            
            if s in self.data:
            
                _cur_res = self.data[s]
                
                _cur_res[0] += _other_res[0]
                _cur_res[1] = min(_cur_res[1], _other_res[1])
                _cur_res[2] = max(_cur_res[2], _other_res[2])
                _cur_res[3] += _other_res[3]
                
            else:
            
                self.data[s] = _other_res
            
        return self
    
    def print(self):
        
        for s in self.data:
            
            d = self.data[s]
            
            print(f"[{s}] {d[1]} / {d[2]} / {round(d[3]/d[0], 2)}")  
            
        print(f"Number of rows processed: {self.n:,}")       

# ==============================================================================
# Key Functions
# ==============================================================================
def read_file(path: str, queues: List[mp.Queue], batch_size: int = 32, max_retries: int = 10, report_every: int = 1000000) -> None:
    """Read the contents of a file and distributed it amongst a list of queues for processing"""
    
    # make the list of queues cyclical
    q_cycle = it.cycle(queues)
    batch = []

    with open(path, "r") as f:
    
        for i, line in enumerate(f):
            
            retries = 0
            
            batch.append(line.strip().split(";"))
            
            # once batch is full, put into queue
            if len(batch) % batch_size == 0:
            
                while True:
                    
                    # get the next queue
                    q_ = next(q_cycle)
                    
                    try:
                        
                        # try to put data into queue
                        q_.put(batch)
                        
                    except:
                        
                        # if it fails, retry up to max_retries
                        retries += 1
                        
                        if retries > max_retries:
                            
                            # if max-retries is exceeded, then carry on
                            # but DO NOT reset the batch so that we don't 
                            # miss any rows.
                            
                            break
                        
                        else:
                            
                            pass
                        
                    else:
                        
                        # if batch is successfullly placed in a queue, reset batch
                        
                        batch = []
                        
                        break
                
            if (i + 1) % report_every == 0:
                
                logging.info(f"[{i+1}] " + "Queue sizes: " + "/".join([str(_.qsize()) for _ in all_queues]))
    
    # once file is completely read, close queues            
    for q in all_queues:
        
        q.close()
            
    return     


def task(queue: mp.Queue, proc_id: int, results: dict) -> Accumulator:
    """Task to read from queue and accumulate measurement data"""

    # instantiate accumulator
    acc = Accumulator()
    
    # keep trying to load from queue
    while True:
    
        try:
            
            data = queue.get(block=True, timeout=5)
            
        except:
            
            logging.error(f"[Worker {proc_id}] No more rows.")
            
            break
        
        # update accumulator
        for row in data:
            
            acc.update(row[0], row[1])
    
    # send results back to a shared dictionary
    results[proc_id] = acc
    
    logging.info(f"Task {proc_id} complete. {acc.n} rows processed.")
    
    return
   
        
if __name__ == "__main__":
    
    parser = argparse.ArgumentParser("1 billion rows challenge (parallel queues)")
    parser.add_argument("--fpath", help="Path to data file", type=str, default="./data/measurements_100mil.txt")
    parser.add_argument("--batch_size", help="Number of rows placed into queues each time", type=int, default=10000)
    parser.add_argument("--n_cpus", help="Number of CPUs to use. Default: max cpus in workstation", type=int, default=mp.cpu_count())
    parser.add_argument("--max_queue_size", help="Maximum number of batches in each queue. Default: 10000", type=int, default=10000)
    
    args = parser.parse_args()
    
    fpath = args.fpath
    n_cpus = args.n_cpus
    batch_size = args.batch_size
    max_retries = 30
    n_workers = n_cpus
    max_q_size = args.max_queue_size
    
    start = dt.datetime.now()
    
    # instantiate dictionary that will collect all the results
    results = mp.Manager().dict()
    
    # instantiate the queues
    all_queues = [mp.Queue(maxsize=max_q_size) for _ in range(n_workers)]
    
    # start read file process
    read_file_process = mp.Process(target=read_file, args=(fpath, all_queues, batch_size, max_retries))
    
    read_file_process.start()
    
    # start processing 
    all_procs = []
    
    for proc_id, q in enumerate(all_queues):
        
        p_ = mp.Process(target=task, kwargs={"queue": q, "proc_id": proc_id, "results": results})
        p_.start()
        all_procs.append(p_)
    
    # wait for all process to finish
    for _ in all_procs:
        
        _.join()
    
    # accumulate results      
    final_result = Accumulator()
    
    for proc_id, acc in results.items():
        
        final_result += acc
        
    final_result.print()
    print(f"Time take: {dt.datetime.now() - start}")
    
    read_file_process.join()
    
    
    
