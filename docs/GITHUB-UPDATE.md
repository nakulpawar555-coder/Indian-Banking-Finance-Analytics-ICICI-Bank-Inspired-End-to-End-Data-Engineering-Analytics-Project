# Private repository update and security review

Recommended repository name: **Banking360-End-to-End-Analytics**.

This distribution is a portable, documentation-rich snapshot, not a direct overwrite of the active Databricks Git folder. The original working notebooks have been preserved as source exports with environment-specific identifiers replaced. The YAML paths now reference the actual .py export files instead of missing .ipynb files. Validate configuration before deployment. A live deployment has not been performed.

## Apply to an existing private repository

1. Back up the existing repository and preserve its history and working cloud configuration. Create a documentation branch in your existing local clone.
2. Extract the package. Copy README.md, docs/, checks/, data/ and powerbi/ (and setup/ if wanted) into the clone after reviewing conflicts. The portable PBIP requires SQL endpoint substitution before use.
3. Preserve live notebook and bundle configuration unless intentionally migrating to the placeholders; inspect the changes separately. Do not overwrite the working job in order to rename a repository.
4. Review and commit the changes. Existing automated workflows, if present, are not removed by this ZIP. Disable unwanted workflows before uploading or merging.
5. In the private repository Settings, rename it to Banking360-End-to-End-Analytics. Leave visibility **Private**. Verify local Git remotes and Databricks Git folder remote afterward.
6. Check the README image rendering, file paths, branch protection and access rights. Do not publish dashboard data or LinkedIn content at this stage.

## Sensitive information

- Secrets are fetched from the Databricks secret scope; never put passwords, tokens, storage keys or client secrets in source code.
- This snapshot excludes Git history, generated bundle state, local Power BI cache and GitHub Actions configuration. It substitutes SQL host/database, workspace host, storage account, catalog and notification address in text configuration.
- Synthetic CSVs are included for reproducibility. Keep any future real banking data outside Git.
- Original portfolio illustrations, editable technical diagrams and historical report previews were retained without altering their visuals. These may contain reference naming or branding. Review them before public sharing; the project is independently authored and unaffiliated.
- Scan the existing Git history separately for secrets; editing the current files does not erase historical credentials. Rotate any credential that was exposed.
- The bundle target named prod comes from the original layout; use a separate practice workspace, update placeholders, validate the file-arrival configuration, and avoid creating duplicate concurrent jobs.

## Scope decisions

No new GitHub CI/CD workflow is included. Power BI Service refresh remains deferred. Batch 003 success is not claimed. The four portfolio illustrations are byte-identical to the supplied originals; technical diagrams and written implementation notes resolve any historical design mismatches. The learning-kit setup and validation steps are included; its long video and transcript are not duplicated in this repository.

The GitHub version retains the working notebooks and YAML at the root. Portable copies are under portable/. The full synthetic CSV archive is available in the separate repository ZIP; row manifest and test batches are included here.
