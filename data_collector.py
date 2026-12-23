import argparse
import json
import logging
import subprocess
import threading
import time
import shlex
import os

from utils import interval_string_to_seconds

import yaml
import sys
from kubernetes import client, config

logging.basicConfig(level=logging.INFO, stream=sys.stdout)

# TODO: dynamically get microservice names
microservices = []

config.load_kube_config()
# Shared by all threads, reuse connections
core_api = client.CoreV1Api()
metrics_api = client.CustomObjectsApi()

vpa_config_file = "vpa_config.yaml"
SERVICE_VPA_CONFIG = {
    "teastore-webui":       {"minCpu": "4000m", "maxCpu": "8000m", "minMemory": "2Gi", "maxMemory": "4Gi"},
    "teastore-image":       {"minCpu": "3000m", "maxCpu": "6000m", "minMemory": "2Gi", "maxMemory": "4Gi"},
    "teastore-persistence": {"minCpu": "2000m", "maxCpu": "4000m", "minMemory": "2Gi", "maxMemory": "4Gi"},
    "teastore-auth":        {"minCpu": "1000m", "maxCpu": "3000m", "minMemory": "2Gi", "maxMemory": "4Gi"},
    "teastore-recommender": {"minCpu": "1000m", "maxCpu": "3000m", "minMemory": "2Gi", "maxMemory": "4Gi"},
    "teastore-registry":    {"minCpu": "250m",  "maxCpu": "1000m", "minMemory": "2Gi", "maxMemory": "4Gi"},
    "teastore-db":          {"minCpu": "1000m", "maxCpu": "3000m", "minMemory": "2Gi", "maxMemory": "4Gi"},
}
locustfile_path = "./locustfile.py"
locust_venv = "./venv/bin" #~/CLionProjects/microservices-demo/src/loadgenerator/venv/bin"
frontend_external_ip = subprocess.check_output(
    "kubectl get nodes -l node-role.kubernetes.io/control-plane "
    "-o jsonpath='{.items[0].status.addresses[?(@.type==\"InternalIP\")].address}'",
    shell=True, text=True).strip() + ":30080/"

class LiteralDumper(yaml.SafeDumper):
    pass

def str_presenter(dumper, data):
    # Use block style for multi-line strings
    if "\n" in data:
        return dumper.represent_scalar("tag:yaml.org,2002:str", data, style="|")
    return dumper.represent_scalar("tag:yaml.org,2002:str", data)

LiteralDumper.add_representer(str, str_presenter)

# Optional: keep key order and avoid long line wrapping
LiteralDumper.ignore_aliases = lambda *args: True

yaml_width = 4096

def create_vpa_yaml(args):
    global microservices
    DEF_all = {"req": {"cpu": "1000m", "memory": "2Gi"}, "lim": {"cpu": "2000m", "memory": "2Gi"}}
    # Note: teastore-db is MySQL, similar to mongodb, often excluded from HPA or given special limits,
    # but we'll use DEF_all as a default and keep it simple.
    # DEF_db = {"req": {"cpu": "2000m", "memory": "512Mi"}, "lim": {"cpu": "2000m", "memory": "512Mi"}}

    # Resources VPA controls, from args
    controlled = [r for r, on in (("cpu", getattr(args, "cpu", False)),
                                  ("memory", getattr(args, "memory", False))) if on]

    all_configs = []

    # 📝 Minimal change: Target only the manifest.yaml file
    fn = "manifest.yaml"
    try:
        with open(fn, "r") as f:
            docs = list(yaml.safe_load_all(f))
    except FileNotFoundError:
        print(f"Error: {fn} not found.")
        return

    DEF = DEF_all  # Using DEF_all for simplicity as per original function structure

    # Augment Deployment docs with default resources if missing
    for d in docs:
        if isinstance(d, dict) and d.get("kind") == "Deployment":
            pod_spec = (((d.get("spec") or {}).get("template") or {}).get("spec") or {})
            for k in ("containers", "initContainers"):
                for c in (pod_spec.get(k, []) or []):
                    r = c.setdefault("resources", {})
                    rq, lm = r.setdefault("requests", {}), r.setdefault("limits", {})
                    rq["cpu"] = DEF["req"]["cpu"]
                    rq["memory"] = DEF["req"]["memory"]
                    lm["cpu"] = DEF["lim"]["cpu"]
                    lm["memory"] = DEF["lim"]["memory"]

            name = (d.get("metadata") or {}).get("name")
            if name:
                microservices.append(name)
    # Add a VPA for Deployments when requested
    if controlled:
        new_docs = []
        for d in docs:
            if isinstance(d, dict) and d.get("kind") == "Deployment":
                name = (d.get("metadata") or {}).get("name")
                cfg = SERVICE_VPA_CONFIG.get(name)
                if not cfg:
                    logging.warning("No VPA config found for '%s'; skipping.", name)
                    continue
                new_docs.append({  # Append to new_docs to avoid modifying docs while iterating
                    "apiVersion": "autoscaling.k8s.io/v1",
                    "kind": "VerticalPodAutoscaler",
                    "metadata": {"name": name},
                    "spec": {
                        "targetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": name},
                        "updatePolicy": {
                            "updateMode": "InPlaceOrRecreate",
                            "minReplicas": 1,
                        },
                        "resourcePolicy": {
                            "containerPolicies": [
                                {
                                    "containerName": "*",
                                    "controlledResources": controlled,
                                    "controlledValues": "RequestsAndLimits",
                                    "minAllowed": {"cpu": cfg["minCpu"], "memory": cfg["minMemory"]},
                                    "maxAllowed": {"cpu": cfg["maxCpu"], "memory": cfg["maxMemory"]},
                                },
                            ]
                        },
                    },
                })
        docs.extend(new_docs)  # Add all new VPAs to the documents list

    all_configs.extend(docs)

    with open(vpa_config_file, "w") as f:
        yaml.dump_all(all_configs, f, default_flow_style=False, Dumper=LiteralDumper, width=yaml_width)

    return DEF_all

def parse_quantity(quantity):
    """
    Parse kubernetes resource quantity to raw value.
    m -> milli (values / 1000)
    k/M/G -> 1000^n
    Ki -> 1024
    Mi -> 1024^2
    Gi -> 1024^3
    """
    if not quantity:
        return 0
    
    # Handle millicores
    if quantity.endswith('m'):
        return int(quantity[:-1])
    
    # Handle limits (bytes)
    multipliers = {
        'k': 1000,
        'M': 1000 ** 2,
        'G': 1000 ** 3,
        'Ki': 1024,
        'Mi': 1024 ** 2,
        'Gi': 1024 ** 3,
        'Ti': 1024 ** 4
    }
    
    for suffix, multiplier in multipliers.items():
        if quantity.endswith(suffix):
            return int(float(quantity[:-len(suffix)]) * multiplier)
            
    # Plain integer
    return int(quantity)


def to_millicores(quantity):
    quantity = str(quantity)
    scale = {'n': 1e-6, 'u': 1e-3, 'm': 1}.get(quantity[-1])
    return float(quantity[:-1]) * scale if scale else float(quantity) * 1000


def get_k8s_metrics(microservice):
    age = "<none>"
    try:
        # _preload_content=False: raw JSON, skips building model objects
        res = core_api.list_namespaced_pod("default", label_selector=f"run={microservice}",
                                           _preload_content=False, _request_timeout=5).data
    except Exception as e:
        logging.warning(f"Could not list pods for {microservice}: {e}")
        res = None

    cpu_req, mem_req, req_pods = 0, 0, 0
    if res:
        for pod in json.loads(res).get("items", []):
            if pod.get("status", {}).get("phase") != "Running":
                continue
            req_pods += 1
            # status holds the applied requests (spec may differ during a resize)
            applied = {cs["name"]: (cs.get("resources") or {}).get("requests")
                       for cs in pod.get("status", {}).get("containerStatuses", []) or []}
            for c in pod["spec"]["containers"]:
                rq = applied.get(c["name"]) or (c.get("resources") or {}).get("requests") or {}
                cpu_req += to_millicores(rq.get("cpu", 0))
                mem_req += parse_quantity(rq.get("memory", "0"))

    cpu = f"{int(cpu_req / req_pods)}m" if req_pods else "-"
    mem = f"{int(mem_req / req_pods / 1024 ** 2)}Mi" if req_pods else "-"

    try:
        pods = metrics_api.list_namespaced_custom_object(
            "metrics.k8s.io", "v1beta1", "default", "pods",
            label_selector=f"run={microservice}", _request_timeout=5)["items"]
    except Exception as e:
        logging.warning(f"No usage metrics for {microservice}: {e}")
        pods = []
    usage = [c["usage"] for p in pods for c in p["containers"]]
    cpu_use = f"{int(sum(to_millicores(u['cpu']) for u in usage) / len(pods))}m" if pods else "-"
    mem_use = f"{int(sum(parse_quantity(u['memory']) for u in usage) / len(pods) / 1024 ** 2)}Mi" if pods else "-"
    return f"{microservice} {cpu} {mem} {cpu_use} {mem_use} {age}"

def record_vpa_numbers(microservice, metric, duration):
    start_time = time.time()
    duration_in_seconds = interval_string_to_seconds(duration)
    output_filename = f"{metric}/{microservice}.txt"

    try:
        with open(output_filename, "w") as hpa_output_file:
            hpa_output_file.write("NAME CPU MEM CPU_USAGE MEM_USAGE AGE\n")
            while time.time() - start_time < duration_in_seconds:
                # Use our new function instead of direct subprocess call
                line = get_k8s_metrics(microservice)
                
                if line:
                    if line.endswith("<none>"):
                        elapsed = int(time.time() - start_time)
                        m, s = divmod(elapsed, 60)
                        computed_age = f"{m}m{s}s" if m else f"{s}s"
                        line = line[:-len("<none>")] + computed_age
                    hpa_output_file.write(line)
                    hpa_output_file.write("\n")
                    hpa_output_file.flush()
                     
                time.sleep(15)

        if os.path.exists(output_filename) and os.stat(output_filename).st_size == 0:
            os.remove(output_filename)
            logging.info(f"Removed empty file for {microservice}")

        logging.info(f"Completed VPA monitoring for {microservice}")
    except Exception as e:
        logging.error(f"Error monitoring VPA for {microservice}: {str(e)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("-c", "--cpu", default=False, action='store_true')
    parser.add_argument("-m", "--memory", default=False, action='store_true')
    parser.add_argument("-r", "--realtime", default=False, action='store_true')
    parser.add_argument("-e", "--erlang", default=False, action='store_true')
    parser.add_argument("-t", "--time", default="10m")

    args = parser.parse_args()
    create_vpa_yaml(args)
    
    # Always force metric to cpu_memory_ for uniform collection
    metric = "cpu_memory_"

    if not metric:
        logging.warning(f"No metrics specified in args.")
        exit(-1)

    hpaApplyCmd = f"kubectl apply -f {vpa_config_file}"
    hpaApplyProcess = subprocess.Popen(hpaApplyCmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    print("Applied app config. Sleeping for 240s while resources provisioned.")
    time.sleep(240)
    print("Running locust workload.")

    print("Collecting VPA data.")
    
    # Ensure directory exists
    if not os.path.exists(metric):
        os.makedirs(metric)

    threads = []
    for hpa in microservices:
        thread = threading.Thread(target=record_vpa_numbers, args=(hpa, metric, args.time))
        # thread.start()
        threads.append(thread)

    locustProcess = None
    if args.erlang is False:
        flags = "--headless"
    else:
        flags = f"--autostart --web-port 8091"
    flags += f" -u 100 -r 1 -t {args.time} -d {metric}"
    if args.realtime is True:
        flags += " --realtime"
    try:

        locustCmd = f"-f {locustfile_path} --host=http://{frontend_external_ip} {flags}"
        logging.info("Applying locust.")
        command = [locust_venv + "/python", locust_venv + "/locust"] + shlex.split(locustCmd)
        locustProcess = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        logging.info("Locust process completed. Sleeping until load builds up.")
        # error_output = locustProcess.stderr.read()
        # if error_output:
        #     logging.error(f"Initial Locust error: {error_output}")
        for thread in threads:
            thread.start()
        stdout, stderr = locustProcess.communicate(timeout=interval_string_to_seconds(args.time) + 90)
    except subprocess.TimeoutExpired:
        logging.error("Locust process timed out")
    finally:
        # Wait for all threads to complete
        for i, thread in enumerate(threads):
            logging.info(f"Waiting for thread {i + 1}/{len(threads)} to complete")
            thread.join()
            logging.info(f"Thread {i + 1}/{len(threads)} completed")

        logging.info("Deleting app config.")
        hpaDeleteCmd = f"kubectl delete -f {vpa_config_file}"
        hpaDeleteProcess = subprocess.Popen(hpaDeleteCmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

        stdout, stderr = hpaDeleteProcess.communicate()

        if hpaDeleteProcess.returncode == 0:
            logging.info("VPA config deleted successfully")
        else:
            logging.error(f"Error deleting VPA config: {stderr}")

        # Clear VPA history so it doesn't seed the next run
        logging.info("Clearing VPA history.")
        subprocess.run("kubectl delete verticalpodautoscalercheckpoints --all", shell=True)
        subprocess.run("kubectl -n kube-system rollout restart deploy/vpa-recommender && "
                       "kubectl -n kube-system rollout status deploy/vpa-recommender --timeout=120s", shell=True)

