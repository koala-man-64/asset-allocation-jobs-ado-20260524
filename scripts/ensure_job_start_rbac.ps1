param(
  [string]$ResourceGroup = "",
  [string]$JobName = "",
  [string]$SubscriptionId = "",
  [string]$StorageAccountName = "",
  [string]$EnvFile = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Write-Usage {
  @"
Usage: ensure_job_start_rbac.ps1 [-ResourceGroup <rg>] [-JobName <job>] [-SubscriptionId <sub>] [-StorageAccountName <account>] [-EnvFile <path>]

Ensures Container App Job identities can view, start, and stop jobs and wake
container apps by assigning a least-privilege operator role at the resource group scope.
When a storage account is configured, also grants Blob Data Contributor at that
storage-account scope so identity-backed storage locks can acquire leases.
"@
}

function Get-EnvValue {
  param(
    [Parameter(Mandatory = $true)][string]$Key,
    [string[]]$Lines
  )

  foreach ($line in $Lines) {
    $trimmed = $line.Trim()
    if ([string]::IsNullOrWhiteSpace($trimmed) -or $trimmed.StartsWith("#")) { continue }
    if ($trimmed -match ("^" + [regex]::Escape($Key) + "=(.*)$")) {
      $value = $matches[1].Trim()
      if (($value.StartsWith('"') -and $value.EndsWith('"')) -or
          ($value.StartsWith("'") -and $value.EndsWith("'"))) {
        $value = $value.Substring(1, $value.Length - 2)
      }
      return $value
    }
  }
  return $null
}

$envPath = $EnvFile
if ([string]::IsNullOrWhiteSpace($envPath)) {
  $envPath = Join-Path (Join-Path $PSScriptRoot "..") ".env"
}

$envLines = @()
if (Test-Path $envPath) {
  $envLines = Get-Content $envPath
}

if ([string]::IsNullOrWhiteSpace($SubscriptionId)) {
  $SubscriptionId = Get-EnvValue -Key "AZURE_SUBSCRIPTION_ID" -Lines $envLines
}

if ([string]::IsNullOrWhiteSpace($SubscriptionId)) {
  $SubscriptionId = Get-EnvValue -Key "SYSTEM_HEALTH_ARM_SUBSCRIPTION_ID" -Lines $envLines
}

if ([string]::IsNullOrWhiteSpace($SubscriptionId)) {
  $SubscriptionId = $env:AZURE_SUBSCRIPTION_ID
  if ([string]::IsNullOrWhiteSpace($SubscriptionId)) {
    $SubscriptionId = $env:SUBSCRIPTION_ID
  }
}

if ([string]::IsNullOrWhiteSpace($SubscriptionId)) {
  $SubscriptionId = (az account show --query id -o tsv) -replace "`r", ""
}

$resolvedResourceGroup = $ResourceGroup
if ([string]::IsNullOrWhiteSpace($resolvedResourceGroup)) {
  $resolvedResourceGroup = Get-EnvValue -Key "SYSTEM_HEALTH_ARM_RESOURCE_GROUP" -Lines $envLines
}
if ([string]::IsNullOrWhiteSpace($resolvedResourceGroup)) {
  $resolvedResourceGroup = Get-EnvValue -Key "RESOURCE_GROUP" -Lines $envLines
}
if ([string]::IsNullOrWhiteSpace($resolvedResourceGroup)) {
  $resolvedResourceGroup = $env:SYSTEM_HEALTH_ARM_RESOURCE_GROUP
}
if ([string]::IsNullOrWhiteSpace($resolvedResourceGroup)) {
  $resolvedResourceGroup = $env:RESOURCE_GROUP
}

$resolvedJobName = $JobName
if ([string]::IsNullOrWhiteSpace($resolvedJobName)) {
  $resolvedJobName = Get-EnvValue -Key "TRIGGER_NEXT_JOB_NAME" -Lines $envLines
}
if ([string]::IsNullOrWhiteSpace($resolvedJobName)) {
  $resolvedJobName = Get-EnvValue -Key "JOB_NAME" -Lines $envLines
}
if ([string]::IsNullOrWhiteSpace($resolvedJobName)) {
  $resolvedJobName = $env:TRIGGER_NEXT_JOB_NAME
}
if ([string]::IsNullOrWhiteSpace($resolvedJobName)) {
  $resolvedJobName = $env:JOB_NAME
}

if ([string]::IsNullOrWhiteSpace($resolvedResourceGroup)) {
  Write-Usage
  Write-Error "Missing required values. Provide -ResourceGroup or set SYSTEM_HEALTH_ARM_RESOURCE_GROUP in .env."
  exit 2
}

$resolvedStorageAccountName = $StorageAccountName
if ([string]::IsNullOrWhiteSpace($resolvedStorageAccountName)) {
  $resolvedStorageAccountName = Get-EnvValue -Key "AZURE_STORAGE_ACCOUNT_NAME" -Lines $envLines
}
if ([string]::IsNullOrWhiteSpace($resolvedStorageAccountName)) {
  $resolvedStorageAccountName = $env:AZURE_STORAGE_ACCOUNT_NAME
}

function Resolve-JobNames {
  param(
    [string]$ResourceGroup,
    [string]$SingleJobName,
    [string[]]$EnvLines
  )

  if (-not [string]::IsNullOrWhiteSpace($SingleJobName)) {
    return @($SingleJobName)
  }

  $allowlist = Get-EnvValue -Key "SYSTEM_HEALTH_ARM_JOBS" -Lines $EnvLines
  if (-not [string]::IsNullOrWhiteSpace($allowlist)) {
    $jobs = $allowlist.Split(",") | ForEach-Object { $_.Trim() } | Where-Object { $_ }
    if ($jobs.Count -gt 0) {
      return @($jobs)
    }
  }

  try {
    $jobs = @(az containerapp job list --resource-group $ResourceGroup --query "[].name" -o tsv --only-show-errors)
    $jobs = $jobs | ForEach-Object { $_.ToString().Trim() } | Where-Object { $_ }
    return @($jobs)
  } catch {
    return @()
  }
}

$jobNames = @(Resolve-JobNames -ResourceGroup $resolvedResourceGroup -SingleJobName $resolvedJobName -EnvLines $envLines)
if ($jobNames.Count -eq 0) {
  Write-Usage
  Write-Error "No job names found. Provide -JobName, set SYSTEM_HEALTH_ARM_JOBS, or ensure jobs exist in the resource group."
  exit 2
}

$rgScope = "/subscriptions/$SubscriptionId/resourceGroups/$resolvedResourceGroup"
$starterRoleName = "Asset Allocation Container App Starter"
$storageBlobRoleName = "Storage Blob Data Contributor"
$starterRoleActions = @(
  "Microsoft.App/containerApps/read",
  "Microsoft.App/containerApps/start/action",
  "Microsoft.App/jobs/read",
  "Microsoft.App/jobs/execution/read",
  "Microsoft.App/jobs/executions/read",
  "Microsoft.App/jobs/start/action",
  "Microsoft.App/jobs/stop/action",
  "Microsoft.App/jobs/stop/execution/action",
  "Microsoft.App/managedEnvironments/read",
  "Microsoft.Resources/subscriptions/resourceGroups/read"
)

$storageScope = ""
if (-not [string]::IsNullOrWhiteSpace($resolvedStorageAccountName)) {
  try {
    $storageScope = (az storage account show `
      --name $resolvedStorageAccountName `
      --resource-group $resolvedResourceGroup `
      --query id `
      -o tsv `
      --only-show-errors) -replace "`r", ""
  } catch {
    Write-Error "Failed to resolve storage account '$resolvedStorageAccountName' in resource group '$resolvedResourceGroup': $($_.Exception.Message)"
    exit 1
  }
  if ([string]::IsNullOrWhiteSpace($storageScope) -or $storageScope -eq "None") {
    Write-Error "Storage account '$resolvedStorageAccountName' did not return a resource ID."
    exit 1
  }
}

function Ensure-StarterRoleDefinition {
  param(
    [string]$RoleName,
    [string]$Scope,
    [string[]]$Actions
  )

  $existingRoleId = ""
  try {
    $existingRoleId = (az role definition list --name $RoleName --query "[0].id" -o tsv --only-show-errors) -replace "`r", ""
  } catch {
    $existingRoleId = ""
  }
  $roleDefinition = [ordered]@{
    Name = $RoleName
    IsCustom = $true
    Description = "View, start, and stop Asset Allocation Container Apps Jobs and wake Container Apps."
    Actions = $Actions
    NotActions = @()
    DataActions = @()
    NotDataActions = @()
    AssignableScopes = @($Scope)
  }
  $tempPath = [System.IO.Path]::GetTempFileName()
  try {
    if (-not [string]::IsNullOrWhiteSpace($existingRoleId) -and $existingRoleId -ne "None") {
      $existingRole = @(az role definition list --name $RoleName --only-show-errors | ConvertFrom-Json)[0]
      $existingActions = @($existingRole.Permissions[0].Actions)
      $normalizedExisting = @{}
      foreach ($action in $existingActions) {
        $normalizedExisting[$action.ToString().ToLowerInvariant()] = $true
      }
      $missingActions = @(
        $Actions | Where-Object {
          -not $normalizedExisting.ContainsKey($_.ToString().ToLowerInvariant())
        }
      )
      if ($missingActions.Count -eq 0) {
        return
      }

      $mergedActions = @($existingActions + $missingActions) | Sort-Object -Unique
      $description = "View, start, and stop Asset Allocation Container Apps Jobs and wake Container Apps."
      $descriptionProperty = @(
        $existingRole.PSObject.Properties | Where-Object { $_.Name -ieq "description" } | Select-Object -First 1
      )
      if ($descriptionProperty.Count -gt 0) {
        $descriptionProperty[0].Value = $description
      } else {
        $existingRole | Add-Member -NotePropertyName "description" -NotePropertyValue $description -Force
      }
      $existingRole.Permissions[0].Actions = $mergedActions
      $existingScopes = @($existingRole.AssignableScopes)
      if ($existingScopes -notcontains $Scope) {
        $existingRole.AssignableScopes = @($existingScopes + $Scope) | Sort-Object -Unique
      }
      $existingRole | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath $tempPath -Encoding UTF8
      az role definition update --role-definition $tempPath --only-show-errors 1>$null
      Write-Host "Updated custom starter role '$RoleName' with missing action(s): $($missingActions -join ', ')."
      return
    }

    $roleDefinition | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $tempPath -Encoding UTF8
    az role definition create --role-definition $tempPath --only-show-errors 1>$null
    Write-Host "Created custom starter role '$RoleName' scoped to $Scope."
  } finally {
    Remove-Item -LiteralPath $tempPath -Force -ErrorAction SilentlyContinue
  }
}

function Get-ObjectPropertyValue {
  param(
    [object]$Object,
    [string]$Name
  )

  if ($null -eq $Object) {
    return $null
  }

  $property = $Object.PSObject.Properties[$Name]
  if ($null -eq $property) {
    return $null
  }

  return $property.Value
}

function Get-JobContainerEnvValue {
  param(
    [object]$JobResource,
    [string]$Key
  )

  $properties = Get-ObjectPropertyValue -Object $JobResource -Name "properties"
  $template = Get-ObjectPropertyValue -Object $properties -Name "template"
  $containers = @(Get-ObjectPropertyValue -Object $template -Name "containers")

  foreach ($container in $containers) {
    if ($null -eq $container) { continue }
    $envItems = @(Get-ObjectPropertyValue -Object $container -Name "env")
    foreach ($envItem in $envItems) {
      if ($null -eq $envItem) { continue }
      $name = Get-ObjectPropertyValue -Object $envItem -Name "name"
      if ($name -eq $Key) {
        return Get-ObjectPropertyValue -Object $envItem -Name "value"
      }
    }
  }

  return $null
}

function Get-FirstEnvOrProcessValue {
  param(
    [string[]]$Keys,
    [string[]]$Lines
  )

  foreach ($key in $Keys) {
    $value = Get-EnvValue -Key $key -Lines $Lines
    if ([string]::IsNullOrWhiteSpace($value)) {
      $envItem = Get-Item -Path "Env:$key" -ErrorAction SilentlyContinue
      if ($null -ne $envItem) {
        $value = $envItem.Value
      }
    }
    if (-not [string]::IsNullOrWhiteSpace($value)) {
      return $value
    }
  }

  return $null
}

function New-ResolvedIdentity {
  param(
    [string]$PrincipalId,
    [string]$ClientId = "",
    [string]$ResourceId = ""
  )

  return [pscustomobject]@{
    PrincipalId = $PrincipalId
    ClientId = $ClientId
    ResourceId = $ResourceId
  }
}

function Resolve-JobRuntimeIdentity {
  param(
    [string]$ResourceGroup,
    [string]$JobName,
    [string[]]$EnvLines
  )

  $jobResource = @(az containerapp job show -g $ResourceGroup -n $JobName -o json --only-show-errors | ConvertFrom-Json)[0]
  $identity = Get-ObjectPropertyValue -Object $jobResource -Name "identity"
  $identityType = Get-ObjectPropertyValue -Object $identity -Name "type"

  if (-not ($identityType -like "*UserAssigned*")) {
    $principalId = Get-ObjectPropertyValue -Object $identity -Name "principalId"
    return New-ResolvedIdentity -PrincipalId $principalId
  }

  $userAssignedIdentities = Get-ObjectPropertyValue -Object $identity -Name "userAssignedIdentities"
  $identityProperties = @()
  if ($null -ne $userAssignedIdentities) {
    $identityProperties = @($userAssignedIdentities.PSObject.Properties)
  }

  if ($identityProperties.Count -eq 0) {
    throw "Job '$JobName' is UserAssigned but has no userAssignedIdentities entries."
  }

  $runtimeClientId = Get-JobContainerEnvValue -JobResource $jobResource -Key "AZURE_CLIENT_ID"
  if ([string]::IsNullOrWhiteSpace($runtimeClientId)) {
    $runtimeClientId = Get-FirstEnvOrProcessValue -Keys @("JOB_RUNTIME_IDENTITY_CLIENT_ID", "AZURE_CLIENT_ID") -Lines $EnvLines
  }

  if (-not [string]::IsNullOrWhiteSpace($runtimeClientId)) {
    $matchingByClient = @(
      $identityProperties | Where-Object {
        $clientId = Get-ObjectPropertyValue -Object $_.Value -Name "clientId"
        -not [string]::IsNullOrWhiteSpace($clientId) -and $clientId -eq $runtimeClientId
      }
    )
    if ($matchingByClient.Count -eq 1) {
      return New-ResolvedIdentity `
        -PrincipalId (Get-ObjectPropertyValue -Object $matchingByClient[0].Value -Name "principalId") `
        -ClientId (Get-ObjectPropertyValue -Object $matchingByClient[0].Value -Name "clientId") `
        -ResourceId $matchingByClient[0].Name
    }
    if ($matchingByClient.Count -gt 1) {
      throw "Job '$JobName' has multiple identities matching AZURE_CLIENT_ID '$runtimeClientId'."
    }
    throw "Job '$JobName' sets AZURE_CLIENT_ID '$runtimeClientId', but that clientId is not assigned to the job."
  }

  $runtimeIdentityResourceId = Get-FirstEnvOrProcessValue -Keys @("JOB_RUNTIME_IDENTITY_RESOURCE_ID") -Lines $EnvLines
  if (-not [string]::IsNullOrWhiteSpace($runtimeIdentityResourceId)) {
    $matchingByResourceId = @(
      $identityProperties | Where-Object {
        $_.Name -eq $runtimeIdentityResourceId
      }
    )
    if ($matchingByResourceId.Count -eq 1) {
      return New-ResolvedIdentity `
        -PrincipalId (Get-ObjectPropertyValue -Object $matchingByResourceId[0].Value -Name "principalId") `
        -ClientId (Get-ObjectPropertyValue -Object $matchingByResourceId[0].Value -Name "clientId") `
        -ResourceId $matchingByResourceId[0].Name
    }
    throw "Job '$JobName' has JOB_RUNTIME_IDENTITY_RESOURCE_ID '$runtimeIdentityResourceId', but that identity is not assigned to the job."
  }

  if ($identityProperties.Count -eq 1) {
    return New-ResolvedIdentity `
      -PrincipalId (Get-ObjectPropertyValue -Object $identityProperties[0].Value -Name "principalId") `
      -ClientId (Get-ObjectPropertyValue -Object $identityProperties[0].Value -Name "clientId") `
      -ResourceId $identityProperties[0].Name
  }

  throw "Job '$JobName' has multiple user-assigned identities but no runtime identity could be resolved from container AZURE_CLIENT_ID or JOB_RUNTIME_IDENTITY_RESOURCE_ID."
}

$failed = 0

try {
  Ensure-StarterRoleDefinition -RoleName $starterRoleName -Scope $rgScope -Actions $starterRoleActions
} catch {
  Write-Error "Failed to ensure starter role definition '$starterRoleName': $($_.Exception.Message)"
  exit 1
}

foreach ($job in $jobNames) {
  $jobName = $job.ToString().Trim()
  if ([string]::IsNullOrWhiteSpace($jobName)) { continue }

  try {
    $resolvedIdentity = Resolve-JobRuntimeIdentity -ResourceGroup $resolvedResourceGroup -JobName $jobName -EnvLines $envLines
  } catch {
    Write-Warning "Failed to resolve runtime identity for '$jobName': $($_.Exception.Message)"
    $failed += 1
    continue
  }

  $principalId = $resolvedIdentity.PrincipalId
  $clientId = $resolvedIdentity.ClientId
  $resourceId = $resolvedIdentity.ResourceId

  if ([string]::IsNullOrWhiteSpace($principalId) -or $principalId -eq "None") {
    Write-Warning "Could not resolve runtime identity principalId for '$jobName' in RG '$resolvedResourceGroup'."
    $failed += 1
    continue
  }

  if (-not [string]::IsNullOrWhiteSpace($clientId) -and $clientId -ne "None" -and
      -not [string]::IsNullOrWhiteSpace($resourceId) -and $resourceId -ne "None") {
    Write-Host "Resolved job runtime identity: job=$jobName principalId=$principalId clientId=$clientId resourceId=$resourceId"
  } elseif (-not [string]::IsNullOrWhiteSpace($clientId) -and $clientId -ne "None") {
    Write-Host "Resolved job runtime identity: job=$jobName principalId=$principalId clientId=$clientId"
  } else {
    Write-Host "Resolved job runtime identity: job=$jobName principalId=$principalId"
  }

  $existing = "0"
  try {
    $existing = (az role assignment list --assignee-object-id $principalId --scope $rgScope --query "[?roleDefinitionName=='$starterRoleName'] | length(@)" -o tsv --only-show-errors) -replace "`r", ""
    if ([string]::IsNullOrWhiteSpace($existing)) { $existing = "0" }
  } catch {
    $existing = "0"
  }

  if ([int]$existing -eq 0) {
    try {
      az role assignment create `
        --assignee-object-id $principalId `
        --assignee-principal-type ServicePrincipal `
        --role $starterRoleName `
        --scope $rgScope `
        --only-show-errors 1>$null
      Write-Host "Granted $starterRoleName at RG scope to $jobName identity ($principalId)."
    } catch {
      Write-Warning "Failed to grant $starterRoleName at RG scope for $jobName ($principalId): $($_.Exception.Message)"
      $failed += 1
    }
  } else {
    Write-Host "$starterRoleName already present at RG scope for $jobName identity ($principalId)."
  }

  if (-not [string]::IsNullOrWhiteSpace($storageScope)) {
    $existingStorageRole = "0"
    try {
      $existingStorageRole = (az role assignment list --assignee-object-id $principalId --scope $storageScope --query "[?roleDefinitionName=='$storageBlobRoleName'] | length(@)" -o tsv --only-show-errors) -replace "`r", ""
      if ([string]::IsNullOrWhiteSpace($existingStorageRole)) { $existingStorageRole = "0" }
    } catch {
      $existingStorageRole = "0"
    }

    if ([int]$existingStorageRole -eq 0) {
      try {
        az role assignment create `
          --assignee-object-id $principalId `
          --assignee-principal-type ServicePrincipal `
          --role $storageBlobRoleName `
          --scope $storageScope `
          --only-show-errors 1>$null
        Write-Host "Granted $storageBlobRoleName at storage account scope to $jobName identity ($principalId)."
      } catch {
        Write-Warning "Failed to grant $storageBlobRoleName at storage account scope for $jobName ($principalId): $($_.Exception.Message)"
        $failed += 1
      }
    } else {
      Write-Host "$storageBlobRoleName already present at storage account scope for $jobName identity ($principalId)."
    }
  }
}

if ($failed -gt 0) {
  exit 1
}
