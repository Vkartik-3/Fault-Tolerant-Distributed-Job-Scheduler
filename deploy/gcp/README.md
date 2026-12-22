# Deploying to Google Compute Engine

One `e2-micro` VM runs the Docker Compose stack, including PostgreSQL in a
container. On every push to `main`, GitHub Actions builds the images and
redeploys them over SSH.

- **Open ports:** only `8081` (scheduler HTTP) accepts internet traffic. SSH is
  reachable only through Google's Identity-Aware Proxy (IAP).
- **Credentials:** GitHub signs in with short-lived tokens (Workload Identity
  Federation), so there is no Google key to store. The database password is a
  GitHub secret, written on the VM to a root-only `.env`.

## Cost

The VM and its 30 GB standard disk fit the
[free tier](https://cloud.google.com/free/docs/free-cloud-features) in
`us-west1`, `us-central1` and `us-east1` (one e2-micro per billing account).
**The public IPv4 address may not be free:** Google's
[pricing page](https://cloud.google.com/vpc/network-pricing) lists $0.005 per
hour for an address in use on a standard VM. Set a budget alert before you start.

## One-time setup

You need a Google Cloud project with billing enabled, and Owner on it.

1. Create a project at <https://console.cloud.google.com/projectcreate> and link
   billing at <https://console.cloud.google.com/billing/projects>.
2. Add a budget alert at <https://console.cloud.google.com/billing/budgets>.
3. Install the CLI and sign in:

   ```bash
   brew install --cask google-cloud-sdk
   gcloud auth login
   ```

4. From the repository root, run the setup script. It creates the network, two
   firewall rules, the VM and the GitHub deployer identity:

   ```bash
   PROJECT_ID=your-project-id deploy/gcp/setup.sh
   ```

5. In GitHub, open **Settings > Secrets and variables > Actions**. Add the
   variables the script printed, and a secret named `POSTGRES_PASSWORD`
   (generate one with `openssl rand -hex 24`).
6. Push to `main`, or re-run the latest CI run for a push to `main`. The
   `deploy` job is skipped until `GCP_DEPLOY` is `true`.

PostgreSQL reads the password only when its data directory is first created.
Changing the secret later also needs an `ALTER ROLE` in the database.

## Run the benchmarks on the VM

```bash
export PROJECT_ID=your-project-id ZONE=us-central1-a
ssh_vm() { gcloud --project "$PROJECT_ID" compute ssh job-scheduler --zone "$ZONE" --tunnel-through-iap --command "$1"; }

ssh_vm 'cd /opt/job-scheduler && sudo BENCH_COMMIT=$(cat COMMIT) nohup scripts/bench.sh results/gcp latency throughput failover crash submit > /tmp/bench.log 2>&1 &'
ssh_vm 'tail -n 30 /tmp/bench.log'      # repeat until the submit result appears
ssh_vm 'sudo tar -C /opt/job-scheduler/results -cf - gcp' | tar -xf - -C results
```

The benchmark adds its own tasks, kills and restarts workers, and deletes nothing.

## Shut down

```bash
# Pause: stops the VM and releases its IP address. The disk and data remain.
gcloud --project "$PROJECT_ID" compute instances stop job-scheduler --zone "$ZONE"
gcloud --project "$PROJECT_ID" compute instances start job-scheduler --zone "$ZONE"
```

Set the GitHub variable `GCP_DEPLOY` to `false` while the VM is stopped, or the
deploy job will fail.

To remove everything, **including the database**, delete the whole project if it
holds nothing else:

```bash
gcloud projects delete "$PROJECT_ID"
```

Otherwise delete the VM and its network:

```bash
gcloud --project "$PROJECT_ID" compute instances delete job-scheduler --zone "$ZONE"
gcloud --project "$PROJECT_ID" compute firewall-rules delete job-scheduler-http job-scheduler-iap-ssh
gcloud --project "$PROJECT_ID" compute networks subnets delete job-scheduler --region "${ZONE%-*}"
gcloud --project "$PROJECT_ID" compute networks delete job-scheduler
```
