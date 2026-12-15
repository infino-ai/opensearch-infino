#!/usr/bin/env bash
# Bring up, or delete, an Azure test host for run.sh: one VM with a
# system-assigned managed identity, and one storage account with a blob
# container the identity may read and write. Everything lives in one resource
# group of its own, so `down` deletes all of it. `up` refuses a group that
# already exists and tags the new one; `down` deletes only that tagged group.
#
#   RG=<new resource group> ACCOUNT=<new storage account> bench/app-suite/azure.sh up
#   RG=<same resource group> bench/app-suite/azure.sh down
#
# `up` prints the VM's address and the INFINO_URI_BASE and INFINO_AZURE_ACCOUNT
# for run.sh. SSH is open only to SSH_FROM (default: this machine's public IP).
set -euo pipefail

cmd=${1:?usage: azure.sh up|down}
RG=${RG:?set RG to a resource group used only for this test}
LOCATION=${LOCATION:-eastus}
VM=${VM:-app-suite-test}
# 16 vCPU, 64 GiB: a full application test run has peaked near 37 GB on one node.
SIZE=${SIZE:-Standard_D16ads_v7}
CONTAINER=${CONTAINER:-app-suite}
SSH_KEY=${SSH_KEY:-$HOME/.ssh/id_rsa}
GROUP_TAG=app-suite-managed

case "$cmd" in
  up)
    ACCOUNT=${ACCOUNT:?set ACCOUNT to a new storage account name (3-24 lowercase letters and digits)}
    if az group show -n "$RG" -o none 2>/dev/null; then
      echo "resource group $RG already exists; refusing to use it" >&2
      exit 1
    fi
    SSH_FROM=${SSH_FROM:-$(curl -sf https://api.ipify.org)/32}
    az group create -n "$RG" -l "$LOCATION" --tags "$GROUP_TAG=true" -o none
    az storage account create -n "$ACCOUNT" -g "$RG" -l "$LOCATION" --sku Standard_LRS --kind StorageV2 \
      --allow-blob-public-access false --min-tls-version TLS1_2 -o none
    az storage container-rm create --storage-account "$ACCOUNT" -g "$RG" -n "$CONTAINER" -o none
    az vm create -g "$RG" -n "$VM" -l "$LOCATION" --size "$SIZE" --image Ubuntu2404 \
      --admin-username azureuser --ssh-key-values "$SSH_KEY.pub" --os-disk-size-gb 128 \
      --assign-identity '[system]' --public-ip-sku Standard --nsg-rule NONE -o none
    az network nsg rule create -g "$RG" --nsg-name "${VM}NSG" -n ssh-from-runner --priority 100 \
      --source-address-prefixes "$SSH_FROM" --destination-port-ranges 22 --protocol Tcp -o none
    principal=$(az vm show -g "$RG" -n "$VM" --query identity.principalId -o tsv)
    scope=$(az storage account show -n "$ACCOUNT" --query id -o tsv)/blobServices/default/containers/$CONTAINER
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
    if ! group_tag=$(az group show -n "$RG" --query 'tags."app-suite-managed"' -o tsv 2>/dev/null); then
      echo "resource group $RG does not exist" >&2
      exit 1
    fi
    if [ "$group_tag" != true ]; then
      echo "refusing to delete $RG: it is not tagged $GROUP_TAG=true by azure.sh up" >&2
      exit 1
    fi
    az group delete -n "$RG" --yes
    echo "deleted resource group $RG"
    ;;
  *)
    echo "usage: azure.sh up|down" >&2
    exit 1
    ;;
esac