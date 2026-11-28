import json
import subprocess
import sys
import random
import hashlib
import time
from pathlib import Path
from mininet.net import Mininet
from mininet.node import OVSSwitch
from NetworkTopology import CreateNetwork
import subprocess



PYTHON = ".venv/bin/python"

host_count = int(sys.argv[1])#40
BS_count = int(sys.argv[2])#1
Alpha = int(sys.argv[3])#3
BucketSize = int(sys.argv[4])#12
HeldKeysPerNode = int(sys.argv[5])#12
DesiredKeysPerNode = int(sys.argv[6])#100
KeyRange = int(sys.argv[7])#250
UpPercentage = 100#int(sys.argv[8])#100

AllHeldKeys = set()


#GENERATE ALL HELD KEYS FIRST AND THEN RANDOMLY PICK DESIRED FROM THE HELD LIST


# Add as many hosts as you want
def Get_HeldKeys_JSON():#Deprec
    res = {}
    for i in range(HeldKeysPerNode):
        temp = random.randint(1, KeyRange)
        res[temp] = hashlib.sha1(str(temp).encode()).hexdigest()
    json_d = json.dumps(res)
    return json_d

def Get_DesiredKeys_JSON():#Deprec
    res = {}
    for i in range(HeldKeysPerNode):
        temp = random.randint(1, KeyRange)
        res[temp] = None
    json_d = json.dumps(res)
    return json_d

def GetHeldDict():
    res = {}
    for i in range(HeldKeysPerNode):
        temp = random.randint(1, KeyRange)
        while temp in res:
            temp = random.randint(1, KeyRange)
        AllHeldKeys.add(temp)
        res[temp] = hashlib.sha1(str(temp).encode()).hexdigest()
    return res
        

def GetDesiredDict(HeldDict):
    res = {}
    if len(AllHeldKeys) < DesiredKeysPerNode:
        for key in AllHeldKeys:
            if key not in HeldDict:
                res[key] = None
        while len(res) < DesiredKeysPerNode:
            temp = random.randint(1, KeyRange)
            if temp not in res and temp not in HeldDict:
                res[temp] = None
    else:
        temp = list(AllHeldKeys)
        temp2 = random.sample(temp, DesiredKeysPerNode)
        for key in temp2:
            res[key] = temp2
    return res




def GetKeysJSON():
    HeldDict = GetHeldDict()
    DesiredDict = GetDesiredDict(HeldDict)
    HeldJSON = json.dumps(HeldDict)
    DesiredJSON = json.dumps(DesiredDict)
    return HeldJSON, DesiredJSON

def VerifyReachability(hosts, timeout=2):
    failures = []
    tested = 0

    for i, source in enumerate(hosts):
        for destination in hosts[i+1:]:
            result = source.cmd(
                f"ping -c 1 -W {timeout} {destination.IP()}"
            )

            tested += 1

            if "1 received" not in result and "1 packets received" not in result:
                failures.append((source.name, destination.name))

    print(f"Tested {tested} host pairs")

    if failures:
        print(f"Failed connections: {len(failures)}")

        for a, b in failures[:20]:
            print(f"  {a} -> {b}")

        return False

    print("All tested host pairs are reachable!")
    return True


if __name__ == "__main__":
    #print(Get_DesiredKeys_JSON())
    #print(Get_HeldKeys_JSON())
    #input("stop")

    net, hosts = net, hosts = CreateNetwork(
    router_count=host_count * 2,
    host_count=host_count,
    extra_links=5,
    seed=42
    )

    net, hosts = CreateNetwork(
    router_count=10,
    host_count=40,
    extra_links=5,
    seed=42
)

    if not VerifyReachability(hosts):
        net.stop()
        raise RuntimeError("Network connectivity verification failed")

    print("Created hosts:", [h.name for h in hosts])

    for host in net.hosts:
        print(host.name, host.IP())
    try:

        processes = {}

        ExperimentID = time.time()

        for i, host in enumerate(hosts):
            if i < BS_count:
                if i == 0:
                    processes[i] = host.popen(f"{PYTHON} pythonKademliaBootstrapNode.py {i} {ExperimentID} 8000")
                    time.sleep(1)
                    continue
                BS_IP = hosts[i-1].IP()
                processes[i] = host.popen(f"{PYTHON} pythonKademliaBootstrapNode.py {i} {ExperimentID} 8000 {BS_IP} 8000")
                time.sleep(2)
            else:
                Held, Desired = GetKeysJSON()
                BS_IP = hosts[random.randint(0, BS_count-1)].IP()
                processes[i] = host.popen([
                    PYTHON, "pythonKademliaNode.py", str(i), str(ExperimentID),
                    "8000", BS_IP, "8000",
                    Held, Desired, str(Alpha), str(BucketSize), str(UpPercentage)], stderr=None)        
                time.sleep(3)
            print(f"Node {i} made")

        for i, process in processes.items():
            print(
                f"Node {i}: PID={process.pid}, "
                f"Exit code={process.poll()}"
            )
        input("Hit enter to end (All nodes have been created)...")
    except KeyboardInterrupt:
        print("\nStopping experiment...", flush=True)
    finally:
        for process in processes.values():
            if process.poll() is None:
                process.terminate()

        for process in processes.values():
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    net.stop()