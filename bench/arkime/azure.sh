#!/usr/bin/env bash
# Bring up, or delete, an Azure test host for run.sh: one VM with a
# system-assigned managed identity, and one storage account with a blob
# container the identity may read and write. Everything lives in one resource
# group of its own, so `down` deletes all of it.
#
#   RG=<new resource group> ACCOUNT=<new storage account> bench/arkime/azure.sh up
#   RG=<same resource group> bench/arkime/azure.sh down
#
# `up` prints the VM's address and the INFINO_URI_BASE and INFINO_AZURE_ACCOUNT
# for run.sh. SSH is open only to SSH_FROM (default: this machine's public IP).
set -euo pipefail

cmd=${1:?usage: azure.sh up|down}
RG=${RG:?set RG to a resource group used only for this test}
LOCATION=${LOCATION:-eastus}
VM=${VM:-arkime-test}
# 16 vCPU, 64 GiB: a full Arkime run has peaked near 37 GB on one node.
SIZE=${SIZE:-Standard_D16ads_v7}
CONTAINER=${CONTAINER:-arkime}
SSH_KEY=${SSH_KEY:-$HOME/.ssh/id_rsa}

case "$cmd" in
  up)
    ACCOUNT=${ACCOUNT:?set ACCOUNT to a new storage account name (3-24 lowercase letters and digits)}
    SSH_FROM=${SSH_FROM:-$(curl -sf https://api.ipify.org)/32}
    az group create -n "$RG" -l "$LOCATION" -o none
    az storage account create -n "$ACCOUNT" -g "$RG" -l "$LOCATION" --sku Standard_LRS --kind StorageV2 \
      --allow-blob-public-access false --min-tls-version TLS1_2 -o none
    az storage container-rm create --storage-account "$ACCOUNT" -g "$RG" -n "$CONTAINER" -o none
    az vm create -g "$RG" -n "$VM" -l "$LOCATION" --size "$SIZE" --image Ubuntu2404 \
      --admin-username azureuser --ssh-key-values "$SSH_KEY.pub" --os-disk-size-gb 128 \
      --assign-identity '[system]' --public-ip-sku Standard --nsg-rule NONE -o none
    az network nsg rule create -g "$RG" --nsg-name "${VM}NSG" -n ssh-from-runner --priority 100 \
      --source-address-prefixes "$SSH_FROM" --destination-port-ranges 22 --protocol Tcp --access Allow -o none
    principal=$(az vm show -g "$RG" -n "$VM" --query identity.principalId -o tsv)
    scope=$(az storage account show -n "$ACCOUNT" -g "$RG" --query id -o tsv)/blobServices/default/containers/$CONTAINER
    az role assignment create --assignee-object-id "$principal" --assignee-principal-type ServicePrincipal \
      --role "Storage Blob Data Contributor" --scope "$scope" -o none
    ip=$(az vm show -d -g "$RG" -n "$VM" --query publicIps -o tsv)
    # Docker and the compose plugin for run.sh.
    ssh -i "$SSH_KEY" -o StrictHostKeyChecking=accept-new "azureuser@$ip" \
      'sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq docker.io docker-compose-v2 git python3 >/dev/null && sudo usermod -aG docker azureuser'
    echo "host:                 azureuser@$ip"
    echo "INFINO_URI_BASE=az://$CONTAINER/runs"
    echo "INFINO_AZURE_ACCOUNT=$ACCOUNT"
    ;;
  down)
    az group delete -n "$RG" --yes
    echo "deleted resource group $RG"
    ;;
  *)
    echo "usage: azure.sh up|down" >&2
    exit 1
    ;;
esac
