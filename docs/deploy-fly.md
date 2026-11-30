# Moving parramacro.com from Render to Fly.io

The repo is already set up for Fly: `fly.toml`, the `Dockerfile`,
`gunicorn.conf.py` and `.github/workflows/fly-deploy.yml`. These steps are
done once, from your own computer. Render keeps serving the site until the
DNS switch in step 7, so there is no downtime.

## 1. Install the Fly CLI and log in

```sh
brew install flyctl        # or: curl -L https://fly.io/install.sh | sh
fly auth login
```

## 2. Create the app and its disk

Run from the repo folder. If the name `parramacro` is taken on Fly, change
`app = ...` in `fly.toml` first.

```sh
fly apps create parramacro
fly volumes create parramacro_data --region iad --size 1
```

## 3. Load your API keys (never commit or paste them anywhere)

Copy the template below into a file named `secrets.env` in the repo folder
(it is git-ignored), fill in the values from Render → your service →
Environment, then import and delete it:

```sh
fly secrets import < secrets.env
rm secrets.env
```

Template (leave out any you don't have):

```sh
# Must match Render exactly
SECRET_KEY=          # changing it logs everyone out
API_KEY_PEPPER=      # changing it breaks every API key your users issued
ADMIN_EMAIL=

# Data sources
FRED_API_KEY=        # GDPNow, macro model, labor nowcast
BLS_API_KEY=
CENSUS_API_KEY=
USDA_NASS_API_KEY=
BANXICO_TOKEN=
TCMB_EVDS_KEY=
ANTHROPIC_API_KEY=   # economist, commentary

# News
NEWSAPI_KEY=
NEWSDATA_KEY=
GNEWS_KEY=
ACLED_EMAIL=
ACLED_PASSWORD=

# Email (verification / password reset)
SMTP_EMAIL=
SMTP_PASSWORD=

# Only if you set them on Render
# BASE_URL=https://parramacro.com
# CORS_ORIGIN=
# HPI_INCLUDE_ZILLOW=1
# HPI_INCLUDE_ZILLOW_ZIP=0
```

`fly secrets list` shows which names are set (never the values).

## 4. First deploy

```sh
fly deploy
```

Open https://parramacro.fly.dev (or your app name) and check that pages load.
The first boot spends a minute or two warming caches.

## 5. Copy the databases from Render

Accounts, password hashes and API keys live in `users.db`; risk-score history
in `georisk.db`. Do this as close to the DNS switch as you can, so sign-ups in
between aren't lost.

1. On the live site, log in as admin and open **Admin → Download backup**
   (`/auth/admin/backup`). You get `parramacro-backup-<date>.tar.gz`.
2. Upload and unpack it on Fly, then restart:

```sh
fly ssh sftp shell
» put parramacro-backup-<date>.tar.gz /data/backup.tar.gz
» exit
fly ssh console -C "sh -c 'cd /data && rm -f users.db-wal users.db-shm georisk.db-wal georisk.db-shm && tar -xzf backup.tar.gz && rm backup.tar.gz'"
fly apps restart parramacro
```

3. Log in on the fly.dev address with your normal account to confirm.

## 6. Point the domain at Fly

```sh
fly certs add parramacro.com
fly certs add www.parramacro.com
fly ips list
```

At your DNS provider, replace the Render records for `parramacro.com` with
the A (IPv4) and AAAA (IPv6) addresses from `fly ips list`, and point `www`
at `parramacro.fly.dev` (CNAME). `fly certs show parramacro.com` reports when
the HTTPS certificate is issued (usually minutes).

## 7. Turn on automatic deploys

```sh
fly tokens create deploy -x 999999h
```

In GitHub → repo Settings → Secrets and variables → Actions:
- **Secret** `FLY_API_TOKEN` = the token above
- **Variable** `FLY_DEPLOY_ENABLED` = `true`

From then on every push to `main`, and every scheduled data refresh that
commits new data, deploys to Fly.

## 8. Shut down Render

After a few days of the site running on Fly, delete the Render service
(and its disk) so billing stops. Take one more **Download backup** first and
keep it somewhere safe.

## Costs and sizing

`fly.toml` asks for a shared-CPU machine with 2 GB RAM, the same memory
as the Render Standard plan, plus a 1 GB volume. If `fly status` and the
metrics tab show memory staying well under 1 GB, try `memory = "1gb"` in
`fly.toml` and `fly deploy` to roughly halve the bill.
