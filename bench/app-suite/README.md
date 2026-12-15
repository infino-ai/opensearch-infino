# An application's test suite on opensearch-infino

`run.sh` builds a plugin node from a given commit with Docker, in proxy mode, with the security plugin off, because the application under test talks to the node over plain HTTP. It clones the application's repository, builds it at the requested ref in the supplied build image, runs the application's test command against the node, and records the node's memory. It exits 0 only when every test passed and the node was still running after the suite. It uses a dedicated Docker compose project (`app-suite`), image and container so it cannot remove or overwrite the host's local stack. Because those names and the port are fixed, a lock allows one run per host at a time. With security off, the node listens on `127.0.0.1` only, on `OPENSEARCH_PORT` (default 9200), and every run ends, failed or not, by saving `node.log` and removing the node with its network and volumes.

The application comes entirely from the environment, with no defaults:

- `APP_REPO`: the application's git repository URL.
- `APP_REF`: the commit to test, as a full 40-character SHA; branches and tags are refused.
- `APP_IMAGE`: the image its build runs in, from a registry. A tag is pulled and pinned to its digest, which `summary.txt` records.
- `APP_BUILD_OPTS`: the build options; set it empty for none.
- `APP_BUILD_CMD`: the command that builds and installs the application; it may use `$APP_BUILD_OPTS`.
- `APP_TEST_CMD`: the command that runs the application's test suite. It must exit non-zero when any test fails: the harness reads pass or fail only from its exit status. It runs with `pipefail`, so a pipe such as `| tee` keeps a failing status.
- `APP_TEST_TIMEOUT` (optional, default `3h`): the time limit for the test command, in `timeout` syntax.

The build command runs in `APP_IMAGE` with the checkout copied to `/app`, and the test command runs in the committed build image with `/app` as its working directory. The built image is cached by the checkout's resolved commit and a hash of `APP_REPO`, `APP_IMAGE`, `APP_BUILD_CMD` and `APP_BUILD_OPTS`, and a cache hit is logged. `summary.txt` records the repository, resolved commit, pinned build image and suite exit status; it does not hold per-file test counts, which must be read from `test.log`.

`azure.sh up` creates a test host on Azure: a VM with a managed identity and a blob container it may use, all in one resource group. It refuses to use a group that already exists and tags the group it creates. `azure.sh down` deletes only a group carrying that tag.

```bash
RG=<resource group> ACCOUNT=<storage account> SSH_KEY=~/.ssh/<key> bench/app-suite/azure.sh up
scp -r bench/app-suite azureuser@<host>:
ssh azureuser@<host> 'APP_REPO="<git url>" APP_REF="<commit>" APP_IMAGE="<build image>" \
  APP_BUILD_OPTS="<build options>" APP_BUILD_CMD="<build command>" APP_TEST_CMD="<test command>" \
  PLUGIN_REF="<commit>" INFINO_URI_BASE=az://app-suite/runs INFINO_AZURE_ACCOUNT="<account>" \
  ./app-suite/run.sh'
RG=<resource group> bench/app-suite/azure.sh down
```

The Azure example needs #452 merged into the `PLUGIN_REF` it tests: until then `docker-compose.yml` does not pass `INFINO_AZURE_ACCOUNT` into the node container, so the node cannot read the account and the run fails. Any other storage `INFINO_URI_BASE` names works the same way.