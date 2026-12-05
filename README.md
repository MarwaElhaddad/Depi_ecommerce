# Depi_ecommerce
An End_To_End ETL E-commerce data integration and Analytics Pipeline
## Target Audience
Data Analysts, Buisness Intelligence Analysts
## Data Scource
8 csv files from [kaggle] (https://www.kaggle.com/datasets/limjeongeun/synthetic-u-s-e-commerce-dataset-1m-orders) 
## Tools
Docker, Airflow, duckdb, dbt, pyspark, kafka

## Windows Setup Guide:
### Clone This Repo
```
git clone https://github.com/MarwaElhaddad/Depi_ecommerce.git
```
### Install and Initialize astro image of Airflow
Make sure docker is running
```
astro dev init
astro dev start --wait 240s
```
---

### Install `uv`, Create `.venv`, and Install `requirements.txt`

Follow these steps in **PowerShell** inside your project folder (where `requirements.txt` is located).

---

#### 1. Open PowerShell in Your Project Directory

Navigate to your project folder:

```powershell
cd  \path\to\your\project
```

---

#### 2. Remove the Existing `.venv` Folder (If Present)

Delete any old or broken `.venv` folder before creating a fresh environment:

```powershell
if (Test-Path .venv) { Remove-Item -Recurse -Force .venv }
```

---

#### 3. Install `uv` on Windows

Run the official `uv` installer in PowerShell:

```powershell
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
```

> **Note:** After installation finishes, **close and reopen PowerShell** (or restart your IDE terminal) so `uv` is loaded into your `PATH`.

Verify that `uv` is installed:

```powershell
uv --version
```

---

#### 4. Create a New Virtual Environment

Run `uv venv` in your project root to create a new `.venv` folder:

```powershell
uv venv
```

*(Optional)* To specify a particular Python version (e.g., Python 3.11 or 3.12):

```powershell
uv venv --python 3.12
```

---

#### 5. Activate the Virtual Environment

Activate `.venv` in PowerShell:

```powershell
.venv\Scripts\Activate.ps1
```

> **If you see an execution policy error**, allow local scripts for the current user and try activating again:
> ```powershell
> Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
> .venv\Scripts\Activate.ps1
> ```

Once activated, your terminal prompt will start with `(.venv)`.

*(If you use Command Prompt `cmd.exe` instead of PowerShell, run `.venv\Scripts\activate.bat`.)*

---

#### 6. Install Dependencies from `requirements.txt`

Install all packages from `requirements.txt` into the active virtual environment:

```powershell
uv pip install -r requirements.txt
```

If you previously experienced file or cache errors, bypass the cache during installation:

```powershell
uv pip install --no-cache -r requirements.txt
```

---

#### 7. Verify Installed Packages

Confirm that your packages (`duckdb`, `pandas`, `pyarrow`, `pyspark`, `dbt-core`, `dbt-duckdb`, `confluent-kafka`) are installed:

```powershell
uv pip list
```