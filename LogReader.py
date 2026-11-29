import sys
from pathlib import Path
import numpy as np

LogTypeFolder = sys.argv[1]
ExperimentNameFolder = sys.argv[2]

def GetLookupTimes(dir):
    res = []
    for filepath in dir.iterdir():
        if filepath.is_file():
            data = filepath.read_text(encoding="utf-8")
            split_data = data.split()
            for i in range(len(split_data)):
                split_data[i] = float(split_data[i])
            res += split_data
    print(split_data)
    return res

def GetMetricsFromDataArr(data_arr):
    print(data_arr)
    print("Min: ", min(data_arr), "ms")
    print("Mean: ", np.mean(data_arr), "ms")
    print("Median: ", np.median(data_arr), "ms")
    for percentile in [25, 50, 90, 95, 99]:
        print(f"{percentile}th Percentile: {np.percentile(data_arr, percentile)}", "ms")
    print("Max: ", max(data_arr), "ms")

def CombineExperiments():
    dir = Path(f"ExperimentLogs/{LogTypeFolder}/{ExperimentNameFolder}")
    if LogTypeFolder == "LookupTimes":
        res = []
        for filepath in dir.iterdir():
            if filepath.is_dir():
                res += GetLookupTimes(filepath)
        return res



def main():
    print("LOG READER RUNNING...")
    data_arr = CombineExperiments()
    GetMetricsFromDataArr(data_arr)


if __name__ == "__main__":
    main()