import hashlib
from kademlia.network import Server
import asyncio
import time
import sys
from pathlib import Path
import json
import random
from kademlia.utils import digest
from KademliaLogger import LoggingServer, EventLogger




#usage . MonontonicID ExperimentID Port BS_Node HeldKeys DesiredKeys
MonotonicID = sys.argv[1]
ExperimentID = sys.argv[2]
MY_IP = sys.argv[3]
Port = sys.argv[4]
BS_IP = sys.argv[5]
BS_Port = sys.argv[6]
HeldKeys = json.loads(sys.argv[7])
DesiredKeys = json.loads(sys.argv[8])
Alpha = int(sys.argv[9])
BucketSize = int(sys.argv[10])
LogFolderName = sys.argv[11]

timeout = 5000.0

def keepRunning():
    return True

async def Start_Peer_Node():

    logger = EventLogger(
        ExperimentID,
        MonotonicID,
        MY_IP
    )

    node = LoggingServer(
        logger,
        alpha=Alpha,
        ksize=BucketSize
    )

    await node.listen(int(Port))

    await node.bootstrap([(BS_IP, int(BS_Port))])

    return node

def log_times(times):
    logdir = Path("ExperimentLogs") / str(ExperimentID)
    logdir.mkdir(parents=True, exist_ok=True)
    filepath = logdir / f"{MonotonicID}.txt"
    with filepath.open("w", encoding="utf-8") as file:
        file.write("Start \n")
        for key, value in times.items():
            file.write(f"{value} \n")
        file.flush()

def log_time(time):
    logdir = Path("ExperimentLogs") / "LookupTimes" / str(LogFolderName) / str(ExperimentID)
    logdir.mkdir(parents=True, exist_ok=True)
    filepath = logdir / f"Node_{MonotonicID}_Lookups.txt"
    filepath.touch(exist_ok=True)
    with filepath.open("a", encoding="utf-8") as file:
        file.write(f"{time} \n")
        file.flush()   

async def Publish_KVs(node, myKV):
    for key, value in myKV.items():
        new_val = hashlib.sha1(str(key).encode("utf-8")).hexdigest()
        #log_time("HELD KEYS:\n")
        #log_time(str(key) + " - " + str(new_val) + "\n")
        await node.set(key, new_val)

async def Get_KVs(node, desired_KV_dict):
    desired_KV = []
    #log_time(" DESIRED KEYS:\n")
    for key in desired_KV_dict.keys():
        desired_KV.append(key)
        #log_time(str(key) + " - " + "UNKNOWN\n")
    result_KV = {}
    times = {}
    i = 0
    while (i < len(desired_KV) and keepRunning()):
        temp_value = node.storage.get(desired_KV[i])
        if temp_value is not None:
            log_time(99999999)
            desired_KV.pop(i)
            continue
        start = time.time_ns()
        if i >= len(desired_KV):
            if len(desired_KV) <= 0:
                continue
            i = i %  len(desired_KV)
        temp = await node.get(desired_KV[i])
        end = time.time_ns()
        if temp != None:
            result_KV[desired_KV[i]] = temp
            my_time = 1
            try:
                my_time = (end - start) / 1000000
            except:
                my_time = 0
            times[desired_KV[i]] = my_time
            desired_KV.pop(i)
            if my_time < timeout and 0 < my_time:
                log_time(str(my_time))# +" - "+ str(desired_KV[i]) +" - "+ str(temp))
        else:
            i = (i+1) % len(desired_KV)
    #log_time(str(key) + " - " + "str(result_KV[key])\n")
    return result_KV, times


        

async def main():
    node = await Start_Peer_Node()
    await Publish_KVs(node, HeldKeys)
    retrieved_KVs, times = await Get_KVs(node, DesiredKeys)
    #log_times(times)
    while True:
        await asyncio.sleep(1)

if __name__ == "__main__":
    print("UPUPUP")
    asyncio.run(main())