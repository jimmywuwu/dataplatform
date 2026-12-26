# 部署到一台 k3s 主機

適合個人使用：一台 Linux（amd64）主機，只跑 python 任務時估計 4 核、8 GB 記憶體、100 GB 磁碟就夠。Spark、Flink 任務要另外安裝 operator，資源也要加大。

chart 會裝好：API 和網頁（同一個服務）、SeaweedFS（S3）、bucket、權限，以及隨機產生的密碼。不會建立 Ingress，外面連不到。

## 1. 準備 image

合併到 `main` 後，Release workflow 會把兩個 image 推到 GHCR。GHCR 的新 package 預設是私有的，請到 GitHub 的 Packages 頁把 `dataplatform-api` 和 `dataplatform-python-runtime` 改成 public，否則主機拉不到。

## 2. 安裝

在主機上執行：

```bash
curl -sfL https://get.k3s.io | sh -s - --disable traefik --write-kubeconfig-mode 600
```

```bash
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
```

安裝 [Helm](https://helm.sh/docs/intro/install/) 後，在這個 repo 的目錄執行：

```bash
helm upgrade --install dp deploy/chart --namespace dataplatform --create-namespace --wait --set image.tag=sha-xxxxxxx
```

`sha-xxxxxxx` 換成 Packages 頁上 `dataplatform-api` 的版本。升級時先 `git pull`，再用新的版本執行同一個指令；密碼和資料都會保留。不要用 `latest`：版本名稱沒變，Helm 就不會更新 pod。

## 3. 連線

取得登入 token：

```bash
kubectl -n dataplatform get secret dp-auth -o jsonpath='{.data.API_TOKEN}' | base64 -d; echo
```

在主機上開一個只聽本機的通道：

```bash
kubectl -n dataplatform port-forward svc/dp-api 8080:80
```

在自己的電腦上用 SSH 接過去，再打開 http://127.0.0.1:8080 ，帳號隨意、密碼是 token：

```bash
ssh -L 8080:127.0.0.1:8080 使用者@主機
```

不要直接把這個服務公開到網路上：它走 HTTP，token 會以明文傳送。主機防火牆只需要開 SSH。

## 4. 建立 finance_pipeline 任務

在主機上建立 `finance.env`（內容為 `FRED_API_KEY=...` 和 `SEC_USER_AGENT=...` 兩行），轉成 Secret 後刪掉檔案：

```bash
kubectl -n dataplatform create secret generic job-finance --from-env-file=finance.env
```

在網頁上：

1. 「檔案」頁上傳 `fp.pyz`。
2. 新增 Python 批次任務，參數 `ingest`，記憶體 `2g`，環境變數 `FP_STORE=s3://finance-lake`，Secret 名稱 `job-finance`。
3. 先手動執行一次，成功後再設定排程。

## 備份

資料都在這台主機的磁碟上（預設是 `/var/lib/rancher/k3s/storage`），**沒有自動備份**，主機壞了就沒了。請用主機商的磁碟快照，或定期把 `finance-lake` bucket 複製到別處。

`helm uninstall` 會保留 Secret 和磁碟區；連 namespace 一起刪才會真的刪掉資料。
