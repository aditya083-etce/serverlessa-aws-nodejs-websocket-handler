import { APIGatewayProxyEvent, APIGatewayProxyResult } from "aws-lambda";
import { DynamoDBClient, PutItemCommand, DeleteItemCommand, ScanCommand } from "@aws-sdk/client-dynamodb";
import { ApiGatewayManagementApi, GoneException } from "@aws-sdk/client-apigatewaymanagementapi";

const resOK = { statusCode: 200, body: "" };

const dydbClient = new DynamoDBClient({});
const apigwManagementApi = new ApiGatewayManagementApi({
  endpoint: process.env["WSSAPIGATEWAYENDPOINT"],
});

const clientsTableName = process.env["CLIENTS_TABLE_NAME"] || "";

export const websocketRouteHandler = async (event: APIGatewayProxyEvent): Promise<APIGatewayProxyResult> => {
  const { connectionId, routeKey } = event.requestContext as { connectionId: string; routeKey: string };
  const body = event.body || "";

  switch (routeKey) {
    case "$connect":
      return connectHandler(event, connectionId);
    case "$disconnect":
      return disconnectHandler(connectionId);
    case "msg":
      return messageHandler(connectionId, body);
    default:
      return resOK;
  }
};

const connectHandler = async (event: APIGatewayProxyEvent, connectionId: string): Promise<APIGatewayProxyResult> => {
  const apikey = event.queryStringParameters?.["x-api-key"];
  const validKey = process.env.WS_API_KEY;
  const deviceId = event.queryStringParameters?.["deviceId"];

  if (!validKey || apikey !== validKey) {
    return { statusCode: 401, body: "UNAUTHORIZED" };
  }

  if (deviceId) {
    const existing = await dydbClient.send(
      new ScanCommand({
        TableName: clientsTableName,
        FilterExpression: "deviceId = :d",
        ExpressionAttributeValues: { ":d": { S: deviceId } },
      }),
    );

    for (const item of existing.Items || []) {
      await dydbClient.send(
        new DeleteItemCommand({
          TableName: clientsTableName,
          Key: { connectionId: item["connectionId"] },
        }),
      );
    }
  }

  await dydbClient.send(
    new PutItemCommand({
      TableName: clientsTableName,
      Item: {
        connectionId: { S: connectionId },
        ...(deviceId && { deviceId: { S: deviceId }})
      },
    }),
  );

  return resOK;
};

const disconnectHandler = async (connectionId: string): Promise<APIGatewayProxyResult> => {
  await dydbClient.send(
    new DeleteItemCommand({
      TableName: clientsTableName,
      Key: { connectionId: { S: connectionId } },
    }),
  );

  return resOK;
};

const messageHandler = async (thisConnectionId: string, message: string): Promise<APIGatewayProxyResult> => {
  // Handle heartbeat pings without broadcasting/scanning DynamoDB
  try {
    const parsed = JSON.parse(message);
    if (parsed.type == "ping") {
      await sendMessage(thisConnectionId, JSON.stringify({ action: "msg", type: "pong" }));
      return resOK;
    }
  } catch {}

  const payload = await dydbClient.send(
    new ScanCommand({
      TableName: clientsTableName,
    }),
  );

  if (payload.Count && payload.Count > 0) {
    for (const item of payload.Items || []) {
      if (item["connectionId"].S !== thisConnectionId) {
        await sendMessage(item["connectionId"].S as string, message);
      }
    }
  } else {
    await sendMessage(
      thisConnectionId,
      JSON.stringify({
        action: "msg",
        type: "warning",
        body: "No other clients connected",
      }),
    );
  }

  return resOK;
};

const sendMessage = async (connectionId: string, message: string) => {
  try {
    await apigwManagementApi.postToConnection({
      ConnectionId: connectionId,
      Data: message,
    });
  } catch (e) {
    if (e instanceof GoneException) {
      await disconnectHandler(connectionId);
      return;
    }
    throw e;
  }
};
