<#
.SYNOPSIS
    Resolves live AWS AvailabilityZoneId -> ZoneName, default VPC, and matching public SubnetId via AWS EC2 API
    (never relying on static AZ-letter mapping), verifies Secrets Manager secret metadata, validates templates,
    and deploys polymarket-bot-base and polymarket-bot-ec2 CloudFormation stacks.

.PARAMETER Region
    Target AWS Region (default: eu-west-2). Supports eu-west-1 fallback.

.PARAMETER ZoneId
    Physical AWS AvailabilityZoneId (default: euw2-az2 for eu-west-2, euw1-az2 for eu-west-1).

.PARAMETER BaseStackName
    Base Infrastructure CloudFormation stack name (default: polymarket-bot-base).

.PARAMETER Ec2StackName
    EC2 Compute CloudFormation stack name (default: polymarket-bot-ec2).

.PARAMETER VpcId
    Optional VPC ID override (defaults to the default VPC in Target Region).

.PARAMETER SubnetId
    Optional public Subnet ID override (must belong to ZoneId).

.PARAMETER ExistingEbsVolumeId
    Optional existing EBS Volume ID to reuse (leave empty to provision a fresh 100 GiB gp3 volume).

.PARAMETER EbsVolumeSizeGb
    EBS volume size in GiB (default: 100).

.PARAMETER InstanceType
    EC2 instance type (default: c8g.xlarge).

.PARAMETER AllowedInboundCidr
    Authorized CIDR for inbound HTTPS (443) and SSH (22) (default: 178.17.13.13/32).

.PARAMETER PolymarketSecretId
    AWS Secrets Manager secret ID (default: polymarket-sniper/clob-credentials).

.PARAMETER LogRetentionDays
    CloudWatch Logs retention days (default: 7).

.PARAMETER AlertEmail
    SNS email address for CloudWatch capacity and loss alarm notifications (default: amuradon@gmail.com; pass "" to disable).

.PARAMETER DryRun
    Validates templates, resolves live AWS IDs, and checks secret metadata without modifying stacks.

.EXAMPLE
    .\infra\deploy-infra.ps1
    .\infra\deploy-infra.ps1 -Region eu-west-1 -ZoneId euw1-az2
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $false)]
    [string]$Region = "eu-west-2",

    [Parameter(Mandatory = $false)]
    [string]$ZoneId = "",

    [Parameter(Mandatory = $false)]
    [string]$BaseStackName = "polymarket-bot-base",

    [Parameter(Mandatory = $false)]
    [string]$Ec2StackName = "polymarket-bot-ec2",

    [Parameter(Mandatory = $false)]
    [string]$VpcId = "",

    [Parameter(Mandatory = $false)]
    [string]$SubnetId = "",

    [Parameter(Mandatory = $false)]
    [string]$ExistingEbsVolumeId = "",

    [Parameter(Mandatory = $false)]
    [int]$EbsVolumeSizeGb = 100,

    [Parameter(Mandatory = $false)]
    [string]$InstanceType = "c8g.xlarge",

    [Parameter(Mandatory = $false)]
    [string]$AllowedInboundCidr = "178.17.13.13/32",

    [Parameter(Mandatory = $false)]
    [string]$PolymarketSecretId = "polymarket-sniper/clob-credentials",

    [Parameter(Mandatory = $false)]
    [int]$LogRetentionDays = 7,

    [Parameter(Mandatory = $false)]
    [string]$AlertEmail = "amuradon@gmail.com",

    [Parameter(Mandatory = $false)]
    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if ([string]::IsNullOrWhiteSpace($ZoneId)) {
    switch ($Region) {
        "eu-west-2" { $ZoneId = "euw2-az2" }
        "eu-west-1" { $ZoneId = "euw1-az2" }
        default { throw "No default ZoneId defined for region '$Region'. Pass -ZoneId explicitly." }
    }
}

$BaseTemplate = Join-Path $PSScriptRoot "polymarket-bot-base.yaml"
$Ec2Template = Join-Path $PSScriptRoot "polymarket-bot-ec2.yaml"
if (-not (Test-Path $BaseTemplate) -or -not (Test-Path $Ec2Template)) {
    throw "CloudFormation templates not found in '$PSScriptRoot'."
}

Write-Host "==========================================================" -ForegroundColor Cyan
Write-Host " Polymarket Bot: ZoneId-Aware Infrastructure Deploy       " -ForegroundColor Cyan
Write-Host " Region: $Region | ZoneId: $ZoneId | DryRun: $($DryRun.IsPresent)" -ForegroundColor Cyan
Write-Host "==========================================================" -ForegroundColor Cyan

function Invoke-AwsText {
    param(
        [string[]]$AwsArgs,
        [string]$FailureMessage
    )
    $raw = & aws @AwsArgs
    if ($LASTEXITCODE -ne 0) {
        throw "$FailureMessage (AWS CLI exit code: $LASTEXITCODE)"
    }
    if ($null -eq $raw) {
        return ""
    }
    return ([string]$raw).Trim()
}

# 1. Verify target ZoneId exists and is available in target region
Write-Host "[1/5] Resolving live Availability Zone for ZoneId '$ZoneId' in '$Region'..." -ForegroundColor Yellow
$AzInfo = Invoke-AwsText -AwsArgs @(
    "ec2", "describe-availability-zones",
    "--region", $Region,
    "--zone-ids", $ZoneId,
    "--query", "AvailabilityZones[0].[ZoneName,State]",
    "--output", "text"
) -FailureMessage "ZoneId '$ZoneId' could not be resolved in '$Region'"
if ([string]::IsNullOrWhiteSpace($AzInfo)) {
    throw "ZoneId '$ZoneId' could not be resolved in '$Region'."
}
$AzParts = $AzInfo -split '\s+'
$ZoneName = $AzParts[0]
$ZoneState = if ($AzParts.Length -gt 1) { $AzParts[1] } else { "" }
if (-not $ZoneName -or $ZoneName -eq "None" -or $ZoneState -ne "available") {
    throw "ZoneId '$ZoneId' is not available in region '$Region' (got: '$AzInfo')."
}
Write-Host "      Live AWS mapping: $ZoneId -> $ZoneName ($ZoneState)" -ForegroundColor Green

# 2. Resolve VPC ID (default VPC if omitted) and matching public Subnet ID for ZoneId
Write-Host "[2/5] Resolving VPC and public Subnet for ZoneId '$ZoneId'..." -ForegroundColor Yellow
if ([string]::IsNullOrWhiteSpace($VpcId)) {
    $VpcId = Invoke-AwsText -AwsArgs @(
        "ec2", "describe-vpcs",
        "--region", $Region,
        "--filters", "Name=isDefault,Values=true",
        "--query", "Vpcs[0].VpcId",
        "--output", "text"
    ) -FailureMessage "Could not resolve default VPC ID in '$Region'"
}
if ([string]::IsNullOrWhiteSpace($VpcId) -or $VpcId -eq "None") {
    throw "Could not resolve VPC ID in '$Region'. Pass -VpcId explicitly."
}

if ([string]::IsNullOrWhiteSpace($SubnetId)) {
    $SubnetId = Invoke-AwsText -AwsArgs @(
        "ec2", "describe-subnets",
        "--region", $Region,
        "--filters", "Name=vpc-id,Values=$VpcId", "Name=availability-zone-id,Values=$ZoneId", "Name=map-public-ip-on-launch,Values=true",
        "--query", "Subnets[0].SubnetId",
        "--output", "text"
    ) -FailureMessage "Failed querying public subnets for ZoneId '$ZoneId' in VPC '$VpcId'"
    if ([string]::IsNullOrWhiteSpace($SubnetId) -or $SubnetId -eq "None") {
        $SubnetId = Invoke-AwsText -AwsArgs @(
            "ec2", "describe-subnets",
            "--region", $Region,
            "--filters", "Name=vpc-id,Values=$VpcId", "Name=availability-zone-id,Values=$ZoneId",
            "--query", "Subnets[0].SubnetId",
            "--output", "text"
        ) -FailureMessage "Failed querying subnets for ZoneId '$ZoneId' in VPC '$VpcId'"
    }
} else {
    $SubnetMeta = Invoke-AwsText -AwsArgs @(
        "ec2", "describe-subnets",
        "--region", $Region,
        "--subnet-ids", $SubnetId,
        "--query", "Subnets[0].[AvailabilityZoneId,VpcId]",
        "--output", "text"
    ) -FailureMessage "Failed inspecting explicit Subnet '$SubnetId' in '$Region'"
    $SubnetParts = $SubnetMeta -split '\s+'
    $ActualZoneId = if ($SubnetParts.Length -gt 0) { $SubnetParts[0] } else { "" }
    $ActualVpcId = if ($SubnetParts.Length -gt 1) { $SubnetParts[1] } else { "" }
    if ($ActualZoneId -ne $ZoneId) {
        throw "Subnet '$SubnetId' belongs to ZoneId '$ActualZoneId', expected '$ZoneId'."
    }
    if ($ActualVpcId -ne $VpcId) {
        throw "Subnet '$SubnetId' belongs to VPC '$ActualVpcId', expected '$VpcId'."
    }
}

if ([string]::IsNullOrWhiteSpace($SubnetId) -or $SubnetId -eq "None") {
    throw "No subnet found in VPC '$VpcId' for ZoneId '$ZoneId' in '$Region'."
}
Write-Host "      Resolved VpcId=$VpcId, SubnetId=$SubnetId ($ZoneId)" -ForegroundColor Green

# 3. Pre-flight check for Secrets Manager secret metadata (never reads secret values)
Write-Host "[3/5] Verifying Secrets Manager metadata for '$PolymarketSecretId' in '$Region'..." -ForegroundColor Yellow
aws secretsmanager describe-secret `
    --region $Region `
    --secret-id $PolymarketSecretId `
    --query "ARN" `
    --output text | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw "Secret '$PolymarketSecretId' does not exist in '$Region'. Create it before deploying."
}
Write-Host "      Secret '$PolymarketSecretId' exists in '$Region'." -ForegroundColor Green

# 4. Validate CloudFormation templates
Write-Host "[4/5] Validating CloudFormation templates..." -ForegroundColor Yellow
aws cloudformation validate-template --region $Region --template-body "file://$BaseTemplate" | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Validation failed for '$BaseTemplate'." }
aws cloudformation validate-template --region $Region --template-body "file://$Ec2Template" | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Validation failed for '$Ec2Template'." }
Write-Host "      Both CloudFormation templates passed validation." -ForegroundColor Green

if ($DryRun.IsPresent) {
    Write-Host "[5/5] Dry-run complete. No CloudFormation stacks were modified." -ForegroundColor Green
    exit 0
}

# 5. Deploy Base and Compute CloudFormation stacks
Write-Host "[5/5] Deploying CloudFormation stacks '$BaseStackName' and '$Ec2StackName'..." -ForegroundColor Yellow
$Ec2StackStatus = ""
try {
    $rawEc2Status = & aws cloudformation describe-stacks `
        --region $Region `
        --stack-name $Ec2StackName `
        --query "Stacks[0].StackStatus" `
        --output text 2>$null
    if ($LASTEXITCODE -eq 0 -and $null -ne $rawEc2Status) {
        $Ec2StackStatus = ([string]$rawEc2Status).Trim()
    }
} catch {
    $Ec2StackStatus = ""
}
if ($Ec2StackStatus -eq "ROLLBACK_COMPLETE") {
    Write-Host "      Stack '$Ec2StackName' is in ROLLBACK_COMPLETE; deleting before redeploy..." -ForegroundColor Yellow
    aws cloudformation delete-stack --region $Region --stack-name $Ec2StackName
    if ($LASTEXITCODE -ne 0) { throw "Failed deleting ROLLBACK_COMPLETE stack '$Ec2StackName'." }
    aws cloudformation wait stack-delete-complete --region $Region --stack-name $Ec2StackName
    if ($LASTEXITCODE -ne 0) { throw "Timed out waiting for '$Ec2StackName' deletion." }
}

aws cloudformation deploy `
    --region $Region `
    --stack-name $BaseStackName `
    --template-file $BaseTemplate `
    --capabilities CAPABILITY_NAMED_IAM `
    --parameter-overrides `
        "AvailabilityZoneId=$ZoneId" `
        "VpcId=$VpcId" `
        "ExistingEbsVolumeId=$ExistingEbsVolumeId" `
        "EbsVolumeSizeGb=$EbsVolumeSizeGb" `
        "LogRetentionDays=$LogRetentionDays" `
        "AllowedInboundCidr=$AllowedInboundCidr" `
        "PolymarketSecretId=$PolymarketSecretId"
if ($LASTEXITCODE -ne 0) { throw "Failed deploying stack '$BaseStackName'." }

aws cloudformation deploy `
    --region $Region `
    --stack-name $Ec2StackName `
    --template-file $Ec2Template `
    --parameter-overrides `
        "BaseStackName=$BaseStackName" `
        "InstanceType=$InstanceType" `
        "AvailabilityZoneId=$ZoneId" `
        "SubnetId=$SubnetId" `
        "PolymarketSecretId=$PolymarketSecretId" `
        "AlertEmail=$AlertEmail"
if ($LASTEXITCODE -ne 0) { throw "Failed deploying stack '$Ec2StackName'." }

Write-Host "---------------- Stack Outputs ($Region) ----------------" -ForegroundColor Cyan
aws cloudformation describe-stacks --region $Region --stack-name $BaseStackName --query "Stacks[0].Outputs" --output table
aws cloudformation describe-stacks --region $Region --stack-name $Ec2StackName --query "Stacks[0].Outputs" --output table
