package cz.polymarket.bot.infra;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Synthetic verification tests for unified Polymarket Bot CloudFormation templates ({@code polymarket-bot-base.yaml},
 * {@code polymarket-bot-ec2.yaml}) and the {@code deploy-polymarket-bot.sh}
 * health-check &amp; auto-rollback script.
 */
class PolymarketBotInfraVerificationTest {

    @TempDir
    Path tempDir;

    @Test
    void shouldDefineBlueGreenS3InfrastructureWithoutLegacyEbsOrSsh() throws Exception {
        Path repoRoot = resolveRepoRoot();
        String baseYaml = Files.readString(repoRoot.resolve("infra/polymarket-bot-base.yaml"));
        String ec2Yaml = Files.readString(repoRoot.resolve("infra/polymarket-bot-ec2.yaml"));
        String converterYaml = Files.readString(repoRoot.resolve("infra/polymarket-bot-parquet-converter.yaml"));
        String deploySh = Files.readString(repoRoot.resolve("infra/deploy-bot.sh"));
        String deployInfraSh = Files.readString(repoRoot.resolve("infra/deploy-infra.sh"));
        String syncS3Sh = Files.readString(repoRoot.resolve("infra/sync-collector-to-s3.sh"));
        String blueGreenSh = Files.readString(repoRoot.resolve("infra/blue-green-rotate.sh"));
        String downloadSh = Files.readString(repoRoot.resolve("scripts/download-collector-data.sh"));
        String convertSh = Files.readString(repoRoot.resolve("scripts/convert-to-parquet.sh"));
        String latencySh = Files.readString(repoRoot.resolve("scripts/measure-exchange-ws-latency.sh"));
        String appProps = Files.readString(repoRoot.resolve("bot/src/main/resources/application.properties"));

        assertThat(baseYaml)
                .contains("AvailabilityZoneId:")
                .contains("RegionDefaults:")
                .contains("ZoneSubnetDefaults:")
                .contains("DefaultSubnetId:")
                .contains("DefaultValue: \"\"")
                .contains("euw2-az2")
                .contains("euw2-az4")
                .contains("euw1-az2")
                .doesNotContain("AvailabilityZone: !Sub \"${AWS::Region}a\"")
                .doesNotContain("Type: AWS::EC2::VPC::Id")
                .doesNotContain("PolymarketBotEbsVolume")
                .doesNotContain("ExistingEbsVolumeId")
                .doesNotContain("EbsVolumeSizeGb")
                .doesNotContain("EbsVolumeId")
                .doesNotContain("EbsAttachAndDescribe")
                .doesNotContain("ec2:AttachVolume")
                .doesNotContain("FromPort: 22")
                .contains("FromPort: 443")
                .contains("PolymarketBotS3SecretsAndCloudWatchAccess")
                .contains("/polymarket-bot/${AWS::StackName}/bot")
                .contains("${PolymarketBotArtifactBucket.Arn}/releases/*")
                .contains("${PolymarketBotArtifactBucket.Arn}/scripts/*")
                .contains("PolymarketBotDataBucket:")
                .contains("ExpireRawCollectorArchives")
                .contains("ExpireConvertedParquetArchives")
                .contains("PolymarketBotS3GatewayEndpoint:")
                .contains("VpcEndpointType: Gateway")
                .contains("PolymarketBotEip:")
                .contains("DataBucketName:")
                .contains("EipAllocationId:")
                .contains("LogGroupName:")
                .contains("LogGroupArn:");

        // Verify shell deploy wrappers sync deploy-polymarket-bot.sh under the IAM-authorized releases/ prefix,
        // auto-detect active Blue/Green instance via EIP, forward AWS_REGION across sudo env_reset, default to eu-west-2,
        // and zero PowerShell scripts remain
        assertThat(deploySh)
                .contains("REGION=\"eu-west-2\"")
                .contains("EipAllocationId")
                .contains("describe-addresses")
                .contains("polymarket-bot-ec2-green")
                .contains("polymarket-bot-ec2-blue")
                .doesNotContain("EC2_STACK_NAME=\"polymarket-bot-ec2\"")
                .contains("releases/deploy-polymarket-bot.sh")
                .doesNotContain("scripts/deploy-polymarket-bot.sh")
                .contains("sudo AWS_REGION=")
                .contains("sudo install -m 0755 -o root -g root");
        assertThat(repoRoot.resolve("infra/deploy-bot.ps1")).doesNotExist();
        assertThat(repoRoot.resolve("infra/deploy-infra.ps1")).doesNotExist();
        assertThat(repoRoot.resolve("scripts/measure-exchange-ws-latency.ps1")).doesNotExist();

        assertThat(deployInfraSh)
                .contains("REGION=\"eu-west-2\"")
                .contains("INSTANCE_TYPE=\"c8g.xlarge\"")
                .contains("ALERT_EMAIL=\"amuradon@gmail.com\"")
                .contains("polymarket-bot-parquet-converter.yaml")
                .contains("describe-route-tables")
                .contains("euw2-az2")
                .contains("euw1-az2")
                .contains("describe-availability-zones")
                .contains("availability-zone-id")
                .doesNotContain("ExistingEbsVolumeId")
                .doesNotContain("\"EbsVolumeSizeGb=")
                .doesNotContain("--ebs-size-gb")
                .doesNotContain("get-secret-value");

        assertThat(downloadSh)
                .contains("AWS_REGION=\"eu-west-2\"")
                .contains("DataBucketName")
                .contains("aws s3 sync")
                .doesNotContain("scp ");
        assertThat(convertSh)
                .contains("positionIds")
                .contains("instance_suffix_re")
                .contains("QUALIFY row_number()");
        assertThat(repoRoot.resolve("scripts/download-collector-data.ps1")).doesNotExist();
        assertThat(repoRoot.resolve("scripts/convert-to-parquet.ps1")).doesNotExist();
        assertThat(latencySh)
                .contains("AWS_REGION=\"eu-west-2\"")
                .contains("aws ssm send-command")
                .contains("EipAllocationId")
                .contains("taskset -c 0")
                .doesNotContain("ssh ")
                .doesNotContain("scp ")
                .doesNotContain("\"polymarket-bot-ec2\"")
                .doesNotContain("i-0e826b5eb507d87be");
        assertThat(appProps)
                .contains("%prod.quarkus.secretsmanager.aws.region=${AWS_REGION:eu-west-2}")
                .contains("polymarket.runtime.standby-collector-only=${POLYMARKET_STANDBY_COLLECTOR_ONLY:false}");

        assertThat(syncS3Sh)
                .contains("raw/")
                .contains("--final")
                .contains("flock");
        assertThat(blueGreenSh)
                .contains("StandbyMode=true")
                .contains("StandbyMode=false")
                .contains("cloud-init status --wait")
                .contains("systemctl disable polymarket-bot")
                .contains("POLYMARKET_STANDBY_COLLECTOR_ONLY=false")
                .contains("associate-address")
                .contains("sync-collector-to-s3.sh --final")
                .doesNotContain("\"polymarket-bot-ec2\"");
        assertThat(blueGreenSh.indexOf("sync-collector-to-s3.sh --final"))
                .as("Blue final S3 flush must execute via SSM before EIP is moved off Blue")
                .isLessThan(blueGreenSh.indexOf("aws ec2 associate-address"));
        assertThat(converterYaml)
                .contains("Runtime: python3.14")
                .contains("set -euo pipefail")
                .contains("cron(30 2 * * ? *)")
                .contains("shutdown -h +90")
                .contains("--jobs 4")
                .contains("MaxSpotInstanceCountExceeded")
                .contains("ec2:CreateAction: RunInstances")
                .contains("iam:CreateServiceLinkedRole")
                .contains("iam:AWSServiceName: spot.amazonaws.com")
                .contains("role/aws-service-role/spot.amazonaws.com/AWSServiceRoleForEC2Spot")
                .contains("duckdb-cli-linux-arm64.tar.gz")
                .contains("Default: c8g.4xlarge")
                .contains("Default: m8g.4xlarge")
                .doesNotContain("on-demand")
                .contains("InstanceInitiatedShutdownBehavior: terminate")
                .contains("AWS::Scheduler::Schedule")
                .contains("ParquetConverterLauncherLogGroup:")
                .contains("LogGroupName: !Sub \"/aws/lambda/${AWS::StackName}-launcher\"")
                .contains("RetentionInDays: 14")
                .contains("DependsOn: ParquetConverterLauncherLogGroup")
                .contains("ParquetConversionFailureAlarm:")
                .contains("Statistic: Maximum")
                .contains("Period: 3600")
                .contains("EvaluationPeriods: 25")
                .contains("DatapointsToAlarm: 25")
                .contains("Default: amuradon@gmail.com");

        assertThat(ec2Yaml)
                .contains("Default: polymarket-bot-base")
                .contains("Default: c8g.xlarge")
                .contains("Default: amuradon@gmail.com")
                .contains("DataEbsVolumeSizeGb:")
                .contains("StandbyMode:")
                .contains("InstanceMetadataTags: enabled")
                .contains("BootStandby")
                .contains("BlockDeviceMappings:")
                .contains("polymarket-s3-sync.timer")
                .contains("OnCalendar=*-*-* *:06/15:00")
                .contains("set -a && source /etc/polymarket-bot/s3-sync.env && set +a")
                .contains("sync-collector-to-s3.sh --final")
                .contains("AvailabilityZoneId:")
                .contains("ZoneSubnetDefaults:")
                .contains("DefaultSubnetId")
                .contains("DefaultValue: \"\"")
                .contains("euw2-az2")
                .contains("euw2-az4")
                .contains("euw1-az2")
                .doesNotContain("RegionDefaults:")
                .doesNotContain("AvailabilityZone: !Sub \"${AWS::Region}a\"")
                .doesNotContain("Type: AWS::EC2::Subnet::Id")
                .doesNotContain("StrategyMode:")
                .doesNotContain("POLYMARKET_STRATEGY_MODE")
                .doesNotContain("POLYMARKET_STRATEGY_NAME")
                .contains("/mnt/ebs/polymarket-bot/collector")
                .contains("\"$MOUNT_DIR/paper\"")
                .contains("\"$MOUNT_DIR/live\"")
                .contains("POLYMARKET_TRADING_DATA_DIR=/mnt/ebs/polymarket-bot")
                .contains("/mnt/ebs/polymarket-bot/state/runtime-state.json")
                .contains("POLYMARKET_EMF_LOG_GROUP=${LogGroupName}")
                .contains("\"emf\": {}")
                .contains("\"InstanceId\": \"${!aws:InstanceId}\"")
                .contains("\"ethtool\"")
                .contains("\"pps_allowance_exceeded\"")
                .contains("\"mem_used_percent\"")
                .contains("PolymarketBotCapacityDashboard:")
                .contains("EnaAllowanceExceededAlarm:")
                .contains("FILL(DIFF(m_bwin),0)+FILL(DIFF(m_bwout),0)+FILL(DIFF(m_pps),0)+FILL(DIFF(m_ct),0)")
                .doesNotContain("DIFF(FILL(")
                .contains("Threshold: 1610612736")
                .contains("StrategyTrueBusyHighAlarm:")
                .contains("PolymarketBotAlertTopic:")
                .contains("-Xms4g")
                .contains("-Xmx4g")
                .contains("polymarket-bot.service")
                .doesNotContain("authorized_keys")
                .doesNotContain("/usr/local/bin/deploy-polymarket-bot.sh");

        // Validate base IAM least-privilege PutMetricData scope and embedded CWAgent + Dashboard JSON
        assertThat(baseYaml)
                .contains("PublishHostMetricsToCloudWatchAgentNamespace")
                .contains("cloudwatch:PutMetricData")
                .contains("cloudwatch:namespace: CWAgent");

        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        Matcher cwMatcher = Pattern.compile(
                "amazon-cloudwatch-agent\\.json\\R(.*?)\\R\\s*EOF", Pattern.DOTALL
        ).matcher(ec2Yaml);
        assertThat(cwMatcher.find()).isTrue();
        var cwJson = mapper.readTree(cwMatcher.group(1));
        assertThat(cwJson.path("logs").path("metrics_collected").has("emf")).isTrue();
        assertThat(cwJson.path("metrics").path("namespace").asText()).isEqualTo("CWAgent");
        assertThat(cwJson.path("metrics").path("append_dimensions").path("InstanceId").asText())
                .isEqualTo("${!aws:InstanceId}");
        assertThat(cwJson.path("metrics").path("metrics_collected").has("ethtool")).isTrue();

        Matcher dashMatcher = Pattern.compile(
                "DashboardBody: !Sub \\|\\R(.*?)\\R\\ROutputs:", Pattern.DOTALL
        ).matcher(ec2Yaml);
        assertThat(dashMatcher.find()).isTrue();
        var dashJson = mapper.readTree(dashMatcher.group(1));
        assertThat(dashJson.path("widgets")).hasSize(8);

        String canonicalScript = Files.readString(repoRoot.resolve("infra/deploy-polymarket-bot.sh"));
        assertThat(canonicalScript)
                .contains("/api/deploy/prepare-restart")
                .contains("/api/deploy/restart-status")
                .contains("/api/deploy/cancel-restart")
                .contains("--drain-timeout-sec")
                .contains("--force")
                .contains("http://127.0.0.1:443/api/health")
                .contains("Rolling back to previous working release");

        assertThat(Files.exists(repoRoot.resolve("infra/live-trading-base.yaml"))).isFalse();
        assertThat(Files.exists(repoRoot.resolve("infra/live-trading-ec2.yaml"))).isFalse();
        assertThat(Files.exists(repoRoot.resolve("infra/data-collector-base.yaml"))).isFalse();
        assertThat(Files.exists(repoRoot.resolve("infra/data-collector-ec2.yaml"))).isFalse();
        assertThat(Files.exists(repoRoot.resolve("infra/deploy-live.ps1"))).isFalse();
        assertThat(Files.exists(repoRoot.resolve("infra/deploy-data.ps1"))).isFalse();
        assertThat(Files.exists(repoRoot.resolve("infra/telegram-alert-base.yaml"))).isFalse();
        assertThat(Files.exists(repoRoot.resolve("infra/telegram-alert-lambda.yaml"))).isFalse();
    }

    @Test
    void shouldEnforceEc2UserDataSizeUnder16KbAndVerifyDeployScriptSuccessAndRollback() throws Exception {
        Path repoRoot = resolveRepoRoot();
        String ec2Yaml = Files.readString(repoRoot.resolve("infra/polymarket-bot-ec2.yaml"));
        String canonicalScript = Files.readString(repoRoot.resolve("infra/deploy-polymarket-bot.sh"))
                .replace("\r\n", "\n")
                .trim();

        Pattern userDataPattern = Pattern.compile(
                "UserData:\\R\\s+Fn::Base64:\\R\\s+Fn::Sub:\\R\\s+- \\|\\R(.*?)\\R\\s+- LogGroupName:",
                Pattern.DOTALL
        );
        Matcher userDataMatcher = userDataPattern.matcher(ec2Yaml);
        assertThat(userDataMatcher.find()).isTrue();
        String unindentedUserData = userDataMatcher.group(1)
                .replaceAll("(?m)^ {14}", "")
                .replace("\r\n", "\n");
        assertThat(unindentedUserData)
                .as("Fn::Sub ${!...} literal blocks must never contain nested ${...} substitutions")
                .doesNotContainPattern("\\$\\{![^}]*\\$\\{");
        String renderedUserData = Pattern.compile("\\$\\{!([^}]+)\\}")
                .matcher(unindentedUserData)
                .replaceAll(mr -> Matcher.quoteReplacement("${" + mr.group(1) + "}"))
                .replace("${AWS::Region}", "eu-west-2")
                .replace("${PolymarketSecretId}", "polymarket-sniper/clob-credentials")
                .replace("${LogGroupName}", "/polymarket-bot/polymarket-bot-base/bot")
                .replace("${ArtifactBucketName}", "polymarket-bot-base-artifacts-943563765293-eu-west-2")
                .replace("${DataBucketName}", "polymarket-bot-base-data-943563765293-eu-west-2");
        assertThat(renderedUserData)
                .doesNotContain("${!")
                .doesNotContain("${AWS::");
        assertThat(renderedUserData.getBytes(StandardCharsets.UTF_8).length)
                .as("EC2 UserData must stay strictly under AWS 16,384-byte limit with safety headroom")
                .isLessThan(14_000);

        if (!isBashWithJqAndTarAvailable()) {
            assertThat(canonicalScript).contains("mv \"$PREVIOUS_DIR\" \"$APP_DIR\"");
            return;
        }

        Path binDir = tempDir.resolve("bin");
        Files.createDirectories(binDir);
        Path deployScript = tempDir.resolve("deploy-polymarket-bot.sh");
        Files.writeString(deployScript, canonicalScript + "\n", StandardCharsets.UTF_8);

        Path appDir = tempDir.resolve("opt/polymarket-bot");
        Path logFile = tempDir.resolve("bot.log");
        Files.writeString(logFile, "synthetic log line\n", StandardCharsets.UTF_8);

        // Mock systemctl and curl reading active release marker from appDir/version.txt
        Files.writeString(binDir.resolve("systemctl"), """
                #!/bin/bash
                exit 0
                """, StandardCharsets.UTF_8);
        Files.writeString(binDir.resolve("curl"), """
                #!/bin/bash
                ARGS="$*"
                if [[ "$ARGS" == *"/api/deploy/prepare-restart"* ]]; then
                  echo '{"restartRequested":true,"readyForRestart":false}'
                  exit 0
                fi
                if [[ "$ARGS" == *"/api/deploy/restart-status"* ]]; then
                  echo '{"restartRequested":true,"readyForRestart":true}'
                  exit 0
                fi
                if [[ "$ARGS" == *"/api/deploy/cancel-restart"* ]]; then
                  echo '{"restartRequested":false}'
                  exit 0
                fi
                VER=$(cat "%s/version.txt" 2>/dev/null || echo "broken")
                if [ "$VER" = "1.0.0" ]; then
                  echo '{"healthy":true,"activeInstances":0}'
                  exit 0
                else
                  echo '{"healthy":false,"issues":["broken release"]}'
                  exit 22
                fi
                """.formatted(toBashPath(appDir)), StandardCharsets.UTF_8);
        makeExecutableIfSupported(binDir.resolve("systemctl"));
        makeExecutableIfSupported(binDir.resolve("curl"));
        makeExecutableIfSupported(deployScript);

        Path release100 = buildReleaseTarball("1.0.0");
        Path release101Broken = buildReleaseTarball("1.0.1-broken");

        // 0. Fail-fast CLI validation: missing --drain-timeout-sec value & unknown option
        Process badOpt1 = runDeployScriptWithArgs(deployScript, binDir, appDir, logFile, "--drain-timeout-sec");
        assertThat(badOpt1.waitFor(10, TimeUnit.SECONDS)).isTrue();
        assertThat(badOpt1.exitValue()).isEqualTo(1);

        Process badOpt2 = runDeployScriptWithArgs(deployScript, binDir, appDir, logFile, "--unknown-flag", toBashPath(release100));
        assertThat(badOpt2.waitFor(10, TimeUnit.SECONDS)).isTrue();
        assertThat(badOpt2.exitValue()).isEqualTo(1);

        // 1. Deploy healthy 1.0.0 with --drain-timeout-sec -> exits 0, APP_DIR contains 1.0.0
        Process p1 = runDeployScriptWithArgs(deployScript, binDir, appDir, logFile, "--drain-timeout-sec", "5", toBashPath(release100));
        assertThat(p1.waitFor(20, TimeUnit.SECONDS)).isTrue();
        assertThat(p1.exitValue()).isZero();
        assertThat(Files.readString(appDir.resolve("version.txt")).trim()).isEqualTo("1.0.0");

        // 2. Deploy broken 1.0.1-broken with --drain-timeout-sec and --force -> fails health check, exits 1, and rolls APP_DIR back to 1.0.0!
        Process p2 = runDeployScriptWithArgs(deployScript, binDir, appDir, logFile, "--drain-timeout-sec", "5", "--force", toBashPath(release101Broken));
        assertThat(p2.waitFor(20, TimeUnit.SECONDS)).isTrue();
        String stderr = new String(p2.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(p2.exitValue()).isEqualTo(1);
        assertThat(stderr).contains("ROLLBACK SUCCESSFUL");
        assertThat(Files.readString(appDir.resolve("version.txt")).trim()).isEqualTo("1.0.0");
        assertThat(Files.readString(tempDir.resolve("opt/polymarket-bot.failed/version.txt")).trim()).isEqualTo("1.0.1-broken");
    }

    @Test
    void shouldVerifyDeployInfraScriptResolvesLiveZoneIdAndFailsFastOnMismatch() throws Exception {
        Path repoRoot = resolveRepoRoot();
        Path deployInfra = repoRoot.resolve("infra/deploy-infra.sh");
        Path binDir = tempDir.resolve("infra-bin");
        Files.createDirectories(binDir);
        Path awsLog = tempDir.resolve("aws-calls.log");

        Files.writeString(binDir.resolve("aws"), """
                #!/bin/bash
                echo "$*" >> "%s"
                ARGS="$*"
                if [[ "$ARGS" == *"describe-availability-zones"* ]]; then
                  if [[ "$ARGS" == *"eu-west-1"* ]]; then
                    echo -e "eu-west-1a\\tavailable"
                  else
                    echo -e "eu-west-2a\\tavailable"
                  fi
                  exit 0
                fi
                if [[ "$ARGS" == *"describe-vpcs"* ]]; then
                  if [[ "$ARGS" == *"eu-west-1"* ]]; then
                    echo "vpc-mock-w1"
                  else
                    echo "vpc-mock-w2"
                  fi
                  exit 0
                fi
                if [[ "$ARGS" == *"describe-subnets"* && "$ARGS" == *"--subnet-ids subnet-wrong-az"* ]]; then
                  echo -e "euw2-az3\\tvpc-mock-w2"
                  exit 0
                fi
                if [[ "$ARGS" == *"describe-subnets"* && "$ARGS" == *"--subnet-ids subnet-wrong-vpc"* ]]; then
                  echo -e "euw2-az2\\tvpc-other"
                  exit 0
                fi
                if [[ "$ARGS" == *"describe-subnets"* ]]; then
                  if [[ "$ARGS" == *"eu-west-1"* ]]; then
                    echo "subnet-mock-w1-az2"
                  else
                    echo "subnet-mock-az2"
                  fi
                  exit 0
                fi
                if [[ "$ARGS" == *"describe-route-tables"* ]]; then
                  if [[ "$ARGS" == *"eu-west-1"* ]]; then
                    echo "rtb-mock-w1"
                  else
                    echo "rtb-mock-w2"
                  fi
                  exit 0
                fi
                if [[ "$ARGS" == *"describe-stacks"* && "$ARGS" == *"ArtifactBucketName"* ]]; then
                  echo "polymarket-bot-artifacts-mock"
                  exit 0
                fi
                if [[ "$ARGS" == *"describe-stacks"* && "$ARGS" == *"StackStatus"* ]]; then
                  exit 254
                fi
                if [[ "$ARGS" == *"describe-stacks"* ]]; then
                  echo "polymarket-bot-artifacts-mock"
                  exit 0
                fi
                if [[ "$ARGS" == *"describe-secret"* ]]; then
                  if [[ "${MOCK_MISSING_SECRET:-false}" == "true" ]]; then
                    exit 254
                  fi
                  echo "arn:aws:secretsmanager:eu-west-2:123456789012:secret:polymarket-sniper/clob-credentials-xxxxxx"
                  exit 0
                fi
                if [[ "$ARGS" == *"validate-template"* ]]; then
                  echo "{}"
                  exit 0
                fi
                exit 0
                """.formatted(toBashPath(awsLog)), StandardCharsets.UTF_8);
        makeExecutableIfSupported(binDir.resolve("aws"));

        // 1. Default eu-west-2 dry-run
        ProcessBuilder dryRunPb = new ProcessBuilder("bash", toBashPath(deployInfra), "--dry-run");
        dryRunPb.environment().put("PATH", toBashPath(binDir) + ":" + System.getenv("PATH"));
        Process dryRunProc = dryRunPb.start();
        assertThat(dryRunProc.waitFor(15, TimeUnit.SECONDS)).isTrue();
        assertThat(dryRunProc.exitValue()).isZero();
        String calls = Files.readString(awsLog);
        assertThat(calls)
                .contains("ec2 describe-availability-zones --region eu-west-2 --zone-ids euw2-az2")
                .contains("availability-zone-id,Values=euw2-az2")
                .contains("secretsmanager describe-secret --region eu-west-2")
                .contains("cloudformation validate-template --region eu-west-2");

        // 2. eu-west-1 fallback dry-run resolves euw1-az2
        Files.writeString(awsLog, "", StandardCharsets.UTF_8);
        ProcessBuilder fallbackPb = new ProcessBuilder("bash", toBashPath(deployInfra), "--region", "eu-west-1", "--dry-run");
        fallbackPb.environment().put("PATH", toBashPath(binDir) + ":" + System.getenv("PATH"));
        Process fallbackProc = fallbackPb.start();
        assertThat(fallbackProc.waitFor(15, TimeUnit.SECONDS)).isTrue();
        assertThat(fallbackProc.exitValue()).isZero();
        assertThat(Files.readString(awsLog))
                .contains("ec2 describe-availability-zones --region eu-west-1 --zone-ids euw1-az2")
                .contains("availability-zone-id,Values=euw1-az2");

        // 3. Non-dry-run deploy passes resolved ZoneId, VpcId, and SubnetId to CloudFormation
        Files.writeString(awsLog, "", StandardCharsets.UTF_8);
        ProcessBuilder deployPb = new ProcessBuilder("bash", toBashPath(deployInfra));
        deployPb.environment().put("PATH", toBashPath(binDir) + ":" + System.getenv("PATH"));
        Process deployProc = deployPb.start();
        assertThat(deployProc.waitFor(15, TimeUnit.SECONDS)).isTrue();
        assertThat(deployProc.exitValue()).isZero();
        String deployCalls = Files.readString(awsLog);
        assertThat(deployCalls)
                .contains("cloudformation deploy --region eu-west-2 --stack-name polymarket-bot-base")
                .contains("AvailabilityZoneId=euw2-az2")
                .contains("VpcId=vpc-mock-w2")
                .contains("RouteTableId=rtb-mock-w2")
                .contains("s3 cp")
                .contains("scripts/sync-collector-to-s3.sh")
                .contains("scripts/convert-to-parquet.sh")
                .contains("cloudformation deploy --region eu-west-2 --stack-name polymarket-bot-ec2-green")
                .contains("SubnetId=subnet-mock-az2")
                .contains("cloudformation deploy --region eu-west-2 --stack-name polymarket-bot-parquet-converter");

        // 4. Mismatched subnet ZoneId or VPC must fail fast
        for (String badSubnet : new String[]{"subnet-wrong-az", "subnet-wrong-vpc"}) {
            ProcessBuilder badSubnetPb = new ProcessBuilder(
                    "bash", toBashPath(deployInfra), "--dry-run", "--subnet-id", badSubnet);
            badSubnetPb.environment().put("PATH", toBashPath(binDir) + ":" + System.getenv("PATH"));
            Process badSubnetProc = badSubnetPb.start();
            assertThat(badSubnetProc.waitFor(15, TimeUnit.SECONDS)).isTrue();
            assertThat(badSubnetProc.exitValue()).isEqualTo(1);
        }

        // 5. Missing Secrets Manager secret must fail fast
        ProcessBuilder missingSecretPb = new ProcessBuilder("bash", toBashPath(deployInfra), "--dry-run");
        missingSecretPb.environment().put("PATH", toBashPath(binDir) + ":" + System.getenv("PATH"));
        missingSecretPb.environment().put("MOCK_MISSING_SECRET", "true");
        Process missingSecretProc = missingSecretPb.start();
        assertThat(missingSecretProc.waitFor(15, TimeUnit.SECONDS)).isTrue();
        assertThat(missingSecretProc.exitValue()).isEqualTo(1);

        // 6. Missing option argument & unknown region without --zone-id must fail fast cleanly
        ProcessBuilder missingArgPb = new ProcessBuilder("bash", toBashPath(deployInfra), "--zone-id");
        Process missingArgProc = missingArgPb.start();
        assertThat(missingArgProc.waitFor(15, TimeUnit.SECONDS)).isTrue();
        assertThat(missingArgProc.exitValue()).isEqualTo(1);
        String missingArgErr = new String(missingArgProc.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(missingArgErr).contains("Missing value for option '--zone-id'");

        ProcessBuilder badRegionPb = new ProcessBuilder(
                "bash", toBashPath(deployInfra), "--dry-run", "--region", "us-east-1");
        badRegionPb.environment().put("PATH", toBashPath(binDir) + ":" + System.getenv("PATH"));
        Process badRegionProc = badRegionPb.start();
        assertThat(badRegionProc.waitFor(15, TimeUnit.SECONDS)).isTrue();
        assertThat(badRegionProc.exitValue()).isEqualTo(1);

        // 7. ROLLBACK_COMPLETE EC2 stack is auto-detected and deleted cleanly before redeploy;
        //    simultaneous blue+green stacks without -e fail fast
        Files.writeString(binDir.resolve("aws"), """
                #!/bin/bash
                echo "$*" >> "%s"
                ARGS="$*"
                if [[ "$ARGS" == *"describe-availability-zones"* ]]; then echo -e "eu-west-2a\\tavailable"; exit 0; fi
                if [[ "$ARGS" == *"describe-vpcs"* ]]; then echo "vpc-mock-w2"; exit 0; fi
                if [[ "$ARGS" == *"describe-subnets"* ]]; then echo "subnet-mock-az2"; exit 0; fi
                if [[ "$ARGS" == *"describe-route-tables"* ]]; then echo "rtb-mock-w2"; exit 0; fi
                if [[ "$ARGS" == *"describe-secret"* ]]; then echo "arn:secret"; exit 0; fi
                if [[ "$ARGS" == *"describe-stacks"* && "$ARGS" == *"polymarket-bot-ec2-blue"* ]]; then echo "ROLLBACK_COMPLETE"; exit 0; fi
                if [[ "$ARGS" == *"describe-stacks"* && "$ARGS" == *"polymarket-bot-ec2-green"* ]]; then
                  if [[ "${MOCK_BOTH_BLUE_GREEN:-false}" == "true" ]]; then echo "CREATE_COMPLETE"; exit 0; fi
                  exit 254
                fi
                if [[ "$ARGS" == *"describe-stacks"* && "$ARGS" == *"polymarket-bot-base"* && "$ARGS" == *"ArtifactBucketName"* ]]; then echo "polymarket-bot-artifacts-mock"; exit 0; fi
                exit 0
                """.formatted(toBashPath(awsLog)), StandardCharsets.UTF_8);
        makeExecutableIfSupported(binDir.resolve("aws"));
        Files.writeString(awsLog, "", StandardCharsets.UTF_8);
        Process rollbackProc = deployPb.start();
        assertThat(rollbackProc.waitFor(15, TimeUnit.SECONDS)).isTrue();
        assertThat(rollbackProc.exitValue()).isZero();
        assertThat(Files.readString(awsLog))
                .contains("cloudformation delete-stack --region eu-west-2 --stack-name polymarket-bot-ec2-blue")
                .contains("cloudformation wait stack-delete-complete --region eu-west-2 --stack-name polymarket-bot-ec2-blue")
                .contains("cloudformation deploy --region eu-west-2 --stack-name polymarket-bot-ec2-blue");

        ProcessBuilder ambiguousPb = new ProcessBuilder("bash", toBashPath(deployInfra));
        ambiguousPb.environment().put("PATH", toBashPath(binDir) + ":" + System.getenv("PATH"));
        ambiguousPb.environment().put("MOCK_BOTH_BLUE_GREEN", "true");
        Process ambiguousProc = ambiguousPb.start();
        assertThat(ambiguousProc.waitFor(15, TimeUnit.SECONDS)).isTrue();
        assertThat(ambiguousProc.exitValue()).isEqualTo(1);
        String ambiguousErr = new String(ambiguousProc.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(ambiguousErr).contains("Multiple Blue/Green EC2 stacks exist");
    }

    private Path buildReleaseTarball(String version) throws Exception {
        Path src = tempDir.resolve("src-" + version);
        Files.createDirectories(src);
        Files.writeString(src.resolve("quarkus-run.jar"), "jar-" + version, StandardCharsets.UTF_8);
        Files.writeString(src.resolve("version.txt"), version + "\n", StandardCharsets.UTF_8);
        Path tarball = tempDir.resolve("bot-" + version + ".tar.gz");
        Process tarProc = new ProcessBuilder(
                "bash", "-c",
                "tar -czf '" + toBashPath(tarball) + "' -C '" + toBashPath(src) + "' ."
        ).start();
        assertThat(tarProc.waitFor(10, TimeUnit.SECONDS)).isTrue();
        assertThat(tarProc.exitValue()).isZero();
        return tarball;
    }

    private Process runDeployScriptWithArgs(Path script, Path binDir, Path appDir, Path logFile, String... extraArgs) throws Exception {
        java.util.List<String> cmd = new java.util.ArrayList<>();
        cmd.add("bash");
        cmd.add(toBashPath(script));
        java.util.Collections.addAll(cmd, extraArgs);
        ProcessBuilder pb = new ProcessBuilder(cmd);
        String currentPath = pb.environment().getOrDefault("PATH", "");
        pb.environment().put("PATH", toBashPath(binDir) + ":" + currentPath);
        pb.environment().put("POLYMARKET_APP_DIR", toBashPath(appDir));
        pb.environment().put("POLYMARKET_LOG_FILE", toBashPath(logFile));
        pb.environment().put("POLYMARKET_HEALTH_MAX_ATTEMPTS", "2");
        return pb.start();
    }

    private static boolean isBashWithJqAndTarAvailable() {
        try {
            Process p = new ProcessBuilder("bash", "-c", "command -v jq >/dev/null && command -v tar >/dev/null").start();
            return p.waitFor(5, TimeUnit.SECONDS) && p.exitValue() == 0;
        } catch (Exception e) {
            return false;
        }
    }

    private static void makeExecutableIfSupported(Path file) {
        try {
            new ProcessBuilder("bash", "-c", "chmod +x '" + toBashPath(file) + "'").start().waitFor(5, TimeUnit.SECONDS);
        } catch (Exception ignored) {
        }
    }

    private static String toBashPath(Path path) {
        String norm = path.toAbsolutePath().toString().replace('\\', '/');
        if (norm.length() >= 3 && Character.isLetter(norm.charAt(0)) && norm.charAt(1) == ':' && norm.charAt(2) == '/') {
            return "/" + Character.toLowerCase(norm.charAt(0)) + norm.substring(2);
        }
        return norm;
    }

    private static Path resolveRepoRoot() {
        Path cwd = Path.of("").toAbsolutePath();
        if (Files.exists(cwd.resolve("infra/polymarket-bot-base.yaml"))) {
            return cwd;
        }
        Path parent = cwd.getParent();
        if (parent != null && Files.exists(parent.resolve("infra/polymarket-bot-base.yaml"))) {
            return parent;
        }
        throw new IllegalStateException("Could not locate repository root from " + cwd);
    }
}
