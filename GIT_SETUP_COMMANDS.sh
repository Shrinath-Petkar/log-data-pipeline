# Git Setup Instructions
# Run these commands one by one in your terminal/command prompt

# ============================================================
# STEP 1 — Install Git (if not already installed)
# Download from: https://git-scm.com/download/win
# ============================================================

# ============================================================
# STEP 2 — Configure Git with your details
# ============================================================
git config --global user.name "Shrinath Petkar"
git config --global user.email "shrinath.petkar@gmail.com"

# ============================================================
# STEP 3 — Create folder and initialize repo
# ============================================================
mkdir log-data-pipeline
cd log-data-pipeline
git init

# ============================================================
# STEP 4 — Add all project files
# Copy these files into the log-data-pipeline folder:
#   - README.md
#   - .gitignore
#   - LICENSE
#   - notebooks/log_processing_bronze.py
#   - notebooks/log_processing_silver.py
#   - notebooks/log_processing_gold.py
# ============================================================

# ============================================================
# STEP 5 — Stage and commit all files
# ============================================================
git add .
git commit -m "Initial commit: Log Data Processing Pipeline

- Bronze layer: Dynamic JSON ingestion from ADLS using Service Principal
- Silver layer: PySpark transformations, null handling, data quality flags
- Gold layer: Aggregated Delta tables registered in Unity Catalog
- Parallel pipeline for posts and comments tables
- ADF pipelines for ingestion and orchestration
- Key Vault integration for secret management"

# ============================================================
# STEP 6 — Create GitHub repository
# 1. Go to https://github.com
# 2. Click '+' → 'New repository'
# 3. Name: log-data-pipeline
# 4. Description: End-to-End Azure Data Engineering Pipeline | Medallion Architecture
# 5. Set to Public
# 6. Do NOT initialize with README (we have our own)
# 7. Click 'Create repository'
# ============================================================

# ============================================================
# STEP 7 — Connect local repo to GitHub and push
# Replace YOUR_USERNAME with your GitHub username
# ============================================================
git remote add origin https://github.com/YOUR_USERNAME/log-data-pipeline.git
git branch -M main
git push -u origin main

# ============================================================
# STEP 8 — Verify
# Go to https://github.com/YOUR_USERNAME/log-data-pipeline
# You should see all files and the README displayed
# ============================================================
