#!/bin/bash
# 方案一：云端镜像同步 Lambda 部署脚本
# 将外区 (Zone3ProxyDevice) 组件状态镜像到内区 (Zone1Core) Thing Shadow
#
# 用法: ./deploy.sh [profile] [region]
# 示例: ./deploy.sh bjs cn-north-1

set -e

PROFILE="${1:-bjs}"
REGION="${2:-cn-north-1}"
FUNCTION_NAME="gg-zone-sync"
ROLE_NAME="GGSyncLambdaRole"
RULE_NAME="gg-zone-sync-schedule"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ACCOUNT_ID=$(aws sts get-caller-identity --profile "$PROFILE" --query Account --output text)

echo "=== Greengrass Zone Sync Lambda 部署 ==="
echo "Profile: $PROFILE | Region: $REGION | Account: $ACCOUNT_ID"

# 1. 打包 Lambda
echo "[1/5] 打包 Lambda 代码..."
cd "$SCRIPT_DIR"
rm -f function.zip
zip -j function.zip index.py

# 2. 创建 IAM 角色（如不存在）
echo "[2/5] 配置 IAM 角色..."
if aws iam get-role --role-name "$ROLE_NAME" --profile "$PROFILE" >/dev/null 2>&1; then
    echo "  角色 $ROLE_NAME 已存在，更新策略..."
else
    echo "  创建角色 $ROLE_NAME..."
    aws iam create-role \
        --role-name "$ROLE_NAME" \
        --assume-role-policy-document file://"$SCRIPT_DIR/trust-policy.json" \
        --profile "$PROFILE" >/dev/null
    sleep 10  # 等待角色传播
fi

# 更新内联策略（替换 account ID）
sed "s/<ACCOUNT_ID>/$ACCOUNT_ID/g" "$SCRIPT_DIR/policy.json" > /tmp/gg-sync-policy.json
aws iam put-role-policy \
    --role-name "$ROLE_NAME" \
    --policy-name GGSyncPolicy \
    --policy-document file:///tmp/gg-sync-policy.json \
    --profile "$PROFILE"

ROLE_ARN="arn:aws-cn:iam::${ACCOUNT_ID}:role/${ROLE_NAME}"

# 3. 创建或更新 Lambda
echo "[3/5] 部署 Lambda 函数..."
if aws lambda get-function --function-name "$FUNCTION_NAME" --region "$REGION" --profile "$PROFILE" >/dev/null 2>&1; then
    echo "  更新已有函数..."
    aws lambda update-function-code \
        --function-name "$FUNCTION_NAME" \
        --zip-file fileb://"$SCRIPT_DIR/function.zip" \
        --region "$REGION" \
        --profile "$PROFILE" \
        --query '{FunctionName:FunctionName,LastModified:LastModified}' 
else
    echo "  创建新函数..."
    aws lambda create-function \
        --function-name "$FUNCTION_NAME" \
        --runtime python3.12 \
        --handler index.lambda_handler \
        --role "$ROLE_ARN" \
        --zip-file fileb://"$SCRIPT_DIR/function.zip" \
        --timeout 30 \
        --region "$REGION" \
        --profile "$PROFILE" \
        --query '{FunctionName:FunctionName,FunctionArn:FunctionArn}'
    sleep 5
fi

FUNCTION_ARN="arn:aws-cn:lambda:${REGION}:${ACCOUNT_ID}:function:${FUNCTION_NAME}"

# 4. 配置 EventBridge 定时规则
echo "[4/5] 配置 EventBridge 定时规则 (每5分钟)..."
RULE_ARN=$(aws events put-rule \
    --name "$RULE_NAME" \
    --schedule-expression "rate(5 minutes)" \
    --state ENABLED \
    --region "$REGION" \
    --profile "$PROFILE" \
    --query 'RuleArn' --output text)

aws lambda add-permission \
    --function-name "$FUNCTION_NAME" \
    --statement-id EventBridgeInvoke \
    --action lambda:InvokeFunction \
    --principal events.amazonaws.com \
    --source-arn "$RULE_ARN" \
    --region "$REGION" \
    --profile "$PROFILE" >/dev/null 2>&1 || true  # 忽略已存在的权限

aws events put-targets \
    --rule "$RULE_NAME" \
    --targets "Id=gg-zone-sync-target,Arn=$FUNCTION_ARN" \
    --region "$REGION" \
    --profile "$PROFILE" >/dev/null

# 5. 验证
echo "[5/5] 手动触发验证..."
aws lambda invoke \
    --function-name "$FUNCTION_NAME" \
    --region "$REGION" \
    --profile "$PROFILE" \
    /tmp/gg-sync-verify.json >/dev/null

RESULT=$(cat /tmp/gg-sync-verify.json)
echo ""
echo "=== 部署完成 ==="
echo "Lambda:      $FUNCTION_ARN"
echo "EventBridge: $RULE_ARN"
echo "同步结果:    $RESULT"
echo ""
echo "查看 Shadow: aws iot-data get-thing-shadow --thing-name Zone1Core --region $REGION --profile $PROFILE /tmp/shadow.json && python3 -m json.tool /tmp/shadow.json"
