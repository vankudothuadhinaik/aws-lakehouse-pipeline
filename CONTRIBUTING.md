# Contributing

Contributions that improve correctness, reproducibility, security, or the clarity of the demo are welcome.

## Before opening a pull request

1. Describe the behavior or failure case you are changing.
2. Keep AWS resources in the project namespace and avoid adding credentials or real customer data.
3. Run `ruff check scripts` and `terraform -chdir=infra fmt -recursive`.
4. If you have access to an AWS sandbox, inspect `terraform plan` before applying any change. Do not include account IDs, ARNs, logs, or data from a personal account in a public issue.
5. Update the README when commands, outputs, or cost boundaries change.

The GitHub Actions workflow runs Python linting and Terraform formatting and validation. It does not create AWS resources.
