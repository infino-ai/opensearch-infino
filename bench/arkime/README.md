# Arkime test suite on opensearch-infino

[Arkime](https://github.com/arkime/arkime) stores its sessions, users and settings in OpenSearch. Its own viewer test suite (`tests/tests.pl --viewer`) loads its test captures and checks every API against what it stored, so it passing end to end means Arkime works on the plugin.

`run.sh` builds the plugin node from a given commit with Docker, in proxy mode, with the security plugin off (Arkime's tests use plain HTTP with no credentials, as in Arkime's CI). It builds Arkime at a pinned commit in the image Arkime's CI uses for these tests, runs the suite against the node, and records the node's memory. It exits 0 only when every test passed.

`azure.sh up` creates a test host on Azure: a VM with a managed identity and a blob container it may use, all in one resource group. `azure.sh down` deletes that group.

```bash
RG=<resource group> ACCOUNT=<storage account> SSH_KEY=~/.ssh/<key> bench/arkime/azure.sh up
scp -r bench/arkime azureuser@<host>:
ssh azureuser@<host> 'PLUGIN_REF=<commit> INFINO_URI_BASE=az://arkime/runs INFINO_AZURE_ACCOUNT=<account> ./arkime/run.sh'
RG=<resource group> bench/arkime/azure.sh down
```

The Azure example needs #452 merged into the `PLUGIN_REF` it tests: until then `docker-compose.yml` does not pass `INFINO_AZURE_ACCOUNT` into the node container, so the node cannot read the account and the run fails. Any other storage `INFINO_URI_BASE` names works the same way.
