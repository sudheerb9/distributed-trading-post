# cloud.py — Optional EC2 wiring for A5 (extra credit).
#
# This module is a stub. The default A5 demo (`measure.py --only a5`) runs the
# autoscaling logic locally: when a trader's request rate exceeds AUTOSCALE_QPS,
# it asks the launcher to spawn a *new local subprocess*. That demonstrates the
# control flow end-to-end without needing AWS credentials.
#
# To run on real EC2 instead:
#   1. pip install boto3
#   2. configure AWS credentials (e.g. `aws configure` or env vars)
#   3. set EC2_AMI_ID / EC2_INSTANCE_TYPE / EC2_KEY_NAME / EC2_SECURITY_GROUP below
#   4. swap launcher.Launcher._spawn_new_trader's body to call ec2_spawn_trader()
#      (it returns the same {trader_id, host, port} dict, so the rest of the code
#      doesn't change).

from __future__ import annotations

import os
from typing import Optional


EC2_AMI_ID = os.environ.get("EC2_AMI_ID", "")
EC2_INSTANCE_TYPE = os.environ.get("EC2_INSTANCE_TYPE", "t3.micro")
EC2_KEY_NAME = os.environ.get("EC2_KEY_NAME", "")
EC2_SECURITY_GROUP = os.environ.get("EC2_SECURITY_GROUP", "")
EC2_REGION = os.environ.get("EC2_REGION", "us-east-1")


def ec2_spawn_trader(trader_id: int, port: int, config_json: str) -> Optional[dict]:
    # Pseudocode for spinning up a new EC2 instance running trader.py.
    #
    # On a real run we'd:
    #   * start an instance with a startup script that:
    #       - installs python + this repo,
    #       - opens `port`,
    #       - runs `python3 trader.py --trader-id {trader_id}` with `config_json` on stdin.
    #   * wait for the instance's public IP to reach a "running" + "status_check_passed" state.
    #   * return {"trader_id": trader_id, "host": <public_ip>, "port": port}.
    #
    # The local fallback in launcher.py just spawns a subprocess on 127.0.0.1 — same
    # protocol, same control flow.
    try:
        import boto3
    except ImportError:
        print("[cloud] boto3 not installed; skipping EC2 path.")
        return None

    if not EC2_AMI_ID or not EC2_KEY_NAME:
        print("[cloud] EC2_AMI_ID / EC2_KEY_NAME not configured; skipping.")
        return None

    user_data = f"""#!/bin/bash
set -e
yum install -y python3 git || apt-get update && apt-get install -y python3 git
git clone https://example/your/repo.git /opt/hw5
cd /opt/hw5/trading_post
echo '{config_json}' | python3 trader.py --trader-id {trader_id} >> /var/log/trader.log 2>&1 &
"""

    ec2 = boto3.resource("ec2", region_name=EC2_REGION)
    instances = ec2.create_instances(
        ImageId=EC2_AMI_ID,
        InstanceType=EC2_INSTANCE_TYPE,
        KeyName=EC2_KEY_NAME,
        SecurityGroups=[EC2_SECURITY_GROUP] if EC2_SECURITY_GROUP else None,
        MinCount=1, MaxCount=1,
        UserData=user_data,
    )
    inst = instances[0]
    inst.wait_until_running()
    inst.reload()
    return {"trader_id": trader_id, "host": inst.public_ip_address, "port": port}


# Failure handling sketch (per the spec hint at the end of A5):
# A trader on EC2 can permanently fail (instance terminated, network partition, etc.).
# Two mechanisms together cover this:
#   1. Heartbeats between traders — same protocol used in §A4 — detect the failure.
#   2. The surviving trader signals the launcher (or a small "supervisor" process) via
#      the SPAWN_TRADER control message, which then calls ec2_spawn_trader() again.
# Because every request_id is idempotent at the warehouse, the new trader can immediately
# accept retried requests without risk of duplicate decrements.
