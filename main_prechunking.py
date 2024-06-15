import os
import mmap
import datetime as dt
from typing import Optional
import logging
import multiprocessing as mp
import argparse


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
def get_chunks(fpath: str, max_cpu: int = 8):
    """Divide file into chunks
    
    This function divides the file into chuncks of data that will be processed in
    parallel.
    
    It returns the cursor position of the start and end of each chunk, rather than
    the file data itself.
    
    Parameters
    ----------
    fpath : str
        Path to file
        
    max_cpu : int
        Number of chunks (plus 1) in the file.
        
        For example, if n_cpu is 2 then the number of chunks is 2 (if the file is exactly
        divisible into 2 parts) or 3.
        
    Returns
    -------
    List[(int, int)]. A list of tuples, each containing the start and end of each chunk.
    """
    
    # open file in bytes as this makes it easier to deal with things like `\n`
    with open(fpath, "r+b") as f:
        
        # get file size (i.e. number of bytes)
        fsize = os.path.getsize(fpath)
        
        # figure out how big each chunk is
        chunk_size = fsize // max_cpu
        
        chunks = []
        
        chunk_start = 0
        
        with mmap.mmap(f.fileno(), 0) as mfile: # no need to use mmap. just fine using default `open`
            
            while chunk_start < fsize:
                
                chunk_end = min(fsize, chunk_start + chunk_size)
                
                # starting from the end of the chunk, look backwards byte by byte to find the newline
                # character.
                # Once found, this is a complete chunk. I.e. it does not contain partial rows.
                while chunk_end > chunk_start:
                    
                    mfile.seek(chunk_end)
                    
                    if mfile.read(1) == b"\n":
                        
                        chunks.append((chunk_start, chunk_end))
                        
                        chunk_start = chunk_end + 1
                        
                    else:
                        
                        chunk_end -= 1
                
                # if no newline is found all the way till chunk_start, this means that the next newline
                # is after chunk_end. So we read a whole line from chunk_start and restart from there.    
                if chunk_end == chunk_start:
                    
                    mfile.seek(chunk_start)
                    
                    mfile.readline()
                    
                    chunk_start = mfile.tell()
                    
    return chunks


def process_chunk(fpath: str, chunk_start: int, chunk_end: int) -> Accumulator:
    """For each chunk of data, summarise it in an Accumulator
    
    Parameters
    ----------
    fpath: str
        Path to file
    
    chunk_start : int
        Start of chunk
        
    chunk_end : int
        End of chunk
        
    Returns
    -------
    Accumulator
    """
    
    acc = Accumulator()
    
    with open(fpath, "r+b") as f:
        
        # point file cursor to the start of the chunk
        f.seek(chunk_start)
        
        # start reading chunk line by line
        # f is an iterator, so we are not loading all the data in at once    
        for line in f:
            
            # if chunk_start is after chunk_end, this means that work for 
            # this chunk is complete
            if chunk_start > chunk_end:
                
                break

            
            # get data. remember that we read the data as bytes. So need to 
            # encode to utf-8 first
            station, measurement = line.decode("utf-8").strip().split(";")
                
            # update data
            acc.update(station, measurement)
            
            # move chunk_start forwards by length of line (this is why we read in bytes)
            chunk_start += len(line)
                            
    return acc

if __name__ == "__main__":
    
    parser = argparse.ArgumentParser("1 billion rows challenge (parallel queues)")
    parser.add_argument("--fpath", help="Path to data file", type=str, default="./data/measurements_100mil.txt")
    parser.add_argument("--n_cpus", help="Number of CPUs to use. Default: max cpus in workstation", type=int, default=mp.cpu_count())
    
    args = parser.parse_args()
    
    fpath = args.fpath
    n_cpus = args.n_cpus
    
    start = dt.datetime.now()
    
    # Get the chunks needed
    chunks = get_chunks(fpath, n_cpus)
    
    print(f"Number of chunks: {len(chunks)}\nTime taken to calculate chunks: {dt.datetime.now() - start}s")
    
    results = []
    
    # assign each chunk to each processor
    with mp.Pool(processes=n_cpus) as pool:
        
        results = [pool.apply_async(process_chunk, args=(fpath, s, e)) for s, e in chunks]
        
        for r in results:
            
            r.wait()
            
    # Accumulate results
    final_result = Accumulator()
    
    for r in results:
        
        final_result += r.get()
        
    final_result.print()
    
    print(f"Time taken: {dt.datetime.now() - start}")
        