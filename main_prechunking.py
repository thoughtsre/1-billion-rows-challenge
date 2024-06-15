import os
import mmap
import math
import datetime as dt
from typing import Optional
import logging
import multiprocessing as mp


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
def get_chunks(fpath: str, max_cpu: int = 8):
    
    max_cpu = min(max_cpu, mp.cpu_count())
    
    with open(fpath, "r+b") as f:
        
        fsize = os.path.getsize(fpath)
        chunk_size = fsize // max_cpu
        
        chunks = []
        
        chunk_start = 0
            
        with mmap.mmap(f.fileno(), 0) as mfile:
            
            while chunk_start < fsize:
                
                chunk_end = min(fsize, chunk_start + chunk_size)
                
                while chunk_end > chunk_start:
                    
                    mfile.seek(chunk_end)
                    
                    if mfile.read(1) == b"\n":
                        
                        chunks.append((chunk_start, chunk_end))
                        
                        chunk_start = chunk_end + 1
                        
                    else:
                        
                        chunk_end -= 1
                        
                if chunk_end == chunk_start:
                    
                    mfile.seek(chunk_start)
                    
                    mfile.readline()
                    
                    chunk_start = mfile.tell()
                    
    return chunks
                    
# def process_chunk(fpath: str, chunk_start: int, chunk_end: int):
    
#     acc = Accumulator()
    
#     with open(fpath, "r+b") as f:
        
#         with mmap.mmap(f.fileno(), 0) as mfile:
            
#             mfile.seek(chunk_start - 1)
#             data = mfile.read(chunk_end - chunk_start).decode("utf-8")
            
#     for line in data.split("\n"):
        
#         print(line.strip().split(";"))
        
#         station, measurement = line.strip().split(";")
        
#         acc.update(station, measurement)
                
#     return acc

def process_chunk(data: str):
    
    acc = Accumulator()
            
    for line in data.split("\n"):
        
        station, measurement = line.strip().split(";")
        
        acc.update(station, measurement)
                
    return acc

if __name__ == "__main__":
    
    fpath = "./1brc/measurements_1mil.txt"
    
    n_processors = 8
    
    start = dt.datetime.now()
    
    chunks = get_chunks(fpath, n_processors*10)
    
    results = []
    
    with mp.Pool(processes=n_processors) as pool:
        
        with open(fpath, "r+b") as f:
        
            with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as mfile:
                
                for chunk_start, chunk_end in chunks:
                    
                    # data = mfile[chunk_start: chunk_end].decode("utf-8")
        
                    results.append(pool.apply_async(process_chunk, args=(mfile[chunk_start: chunk_end].decode("utf-8"),)))
        
        for r in results:
            
            r.wait()
            
            
    final_result = Accumulator()
    
    for r in results:
        
        final_result += r.get()
        
    final_result.print()
    
    print(f"Time taken: {dt.datetime.now() - start}")
        