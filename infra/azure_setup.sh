#!/usr/bin/env bash
# Create the Azure Data Lake Storage Gen2 account for WikiStream.
# Prereqs: Azure CLI installed, `az login` done, Azure for Students subscription selected.
#   bash infra/azure_setup.sh
set -euo pipefail

RG="${RG:-rg-wikistream}"
LOCATION="${LOCATION:-centralindia}"
ACCOUNT="${ACCOUNT:-wikistream$RANDOM}"   # 3-24 lowercase letters/digits, globally unique
CONTAINER="${CONTAINER:-lake}"

echo "Creating resource group $RG in $LOCATION"
az group create --name "$RG" --location "$LOCATION" --output none

echo "Creating storage account $ACCOUNT (hierarchical namespace = ADLS Gen2)"
az storage account create \
  --name "$ACCOUNT" --resource-group "$RG" --location "$LOCATION" \
  --sku Standard_LRS --kind StorageV2 --hns true \
  --min-tls-version TLS1_2 --allow-blob-public-access false --output none

KEY=$(az storage account keys list --resource-group "$RG" --account-name "$ACCOUNT" --query "[0].value" -o tsv)

echo "Creating filesystem (container) $CONTAINER"
az storage fs create --name "$CONTAINER" --account-name "$ACCOUNT" --account-key "$KEY" --output none

echo "Applying lifecycle policy (bronze -> cool tier after 30 days)"
az storage account management-policy create \
  --account-name "$ACCOUNT" --resource-group "$RG" --policy @infra/lifecycle-policy.json --output none

CONN=$(az storage account show-connection-string --resource-group "$RG" --name "$ACCOUNT" -o tsv)

cat <<EOF

Done. Add these lines to your .env (never commit .env):

LAKE_ROOT=abfss://$CONTAINER@$ACCOUNT.dfs.core.windows.net
AZURE_STORAGE_ACCOUNT=$ACCOUNT
AZURE_STORAGE_KEY=$KEY
AZURE_STORAGE_CONNECTION_STRING=$CONN

Then set a budget alert in the portal: Cost Management -> Budgets -> e.g. \$10/month.
To delete everything later:  az group delete --name $RG --yes
EOF
