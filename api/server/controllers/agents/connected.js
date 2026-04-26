const { logger } = require('@librechat/data-schemas');
const { createEdgeCollector, filterOrphanedEdges } = require('@librechat/api');
const { ResourceType, PermissionBits } = require('librechat-data-provider');
const { checkPermission } = require('~/server/services/PermissionService');
const db = require('~/models');

/**
 * Initializes the full connected handoff graph for an agent so API-driven runs
 * include the same specialist nodes that the main chat path loads.
 */
async function initializeConnectedAgentGraph({
  req,
  res,
  primaryAgent,
  primaryConfig,
  initializeAgent,
  loadTools,
  conversationId,
  parentMessageId,
  allowedProviders,
}) {
  const agentConfigs = new Map();
  const agentToolContexts = new Map();
  const skippedAgentIds = new Set();

  let userMCPAuthMap = primaryConfig.userMCPAuthMap;

  agentToolContexts.set(primaryConfig.id, {
    agent: primaryAgent,
    toolRegistry: primaryConfig.toolRegistry,
    userMCPAuthMap: primaryConfig.userMCPAuthMap,
    tool_resources: primaryConfig.tool_resources,
    actionsEnabled: primaryConfig.actionsEnabled,
  });

  async function processAgent(agentId) {
    const agent = await db.getAgent({ id: agentId });
    if (!agent) {
      logger.warn(
        `[initializeConnectedAgentGraph] Handoff agent ${agentId} not found, skipping`,
      );
      skippedAgentIds.add(agentId);
      return null;
    }

    const hasAccess = await checkPermission({
      userId: req.user.id,
      role: req.user.role,
      resourceType: ResourceType.AGENT,
      resourceId: agent._id,
      requiredPermission: PermissionBits.VIEW,
    });

    if (!hasAccess) {
      logger.warn(
        `[initializeConnectedAgentGraph] User ${req.user.id} lacks VIEW access to handoff agent ${agentId}, skipping`,
      );
      skippedAgentIds.add(agentId);
      return null;
    }

    const config = await initializeAgent(
      {
        req,
        res,
        loadTools,
        requestFiles: [],
        conversationId,
        parentMessageId,
        agent,
        endpointOption: {
          endpoint: agent.provider,
          model_parameters: agent.model_parameters ?? {},
        },
        allowedProviders,
        isInitialAgent: false,
      },
      {
        getConvoFiles: db.getConvoFiles,
        getFiles: db.getFiles,
        getUserKey: db.getUserKey,
        getMessages: db.getMessages,
        updateFilesUsage: db.updateFilesUsage,
        getUserKeyValues: db.getUserKeyValues,
        getUserCodeFiles: db.getUserCodeFiles,
        getToolFilesByIds: db.getToolFilesByIds,
        getCodeGeneratedFiles: db.getCodeGeneratedFiles,
      },
    );

    if (userMCPAuthMap != null) {
      Object.assign(userMCPAuthMap, config.userMCPAuthMap ?? {});
    } else {
      userMCPAuthMap = config.userMCPAuthMap;
    }

    agentConfigs.set(agentId, config);
    agentToolContexts.set(agentId, {
      agent,
      toolRegistry: config.toolRegistry,
      userMCPAuthMap: config.userMCPAuthMap,
      tool_resources: config.tool_resources,
      actionsEnabled: config.actionsEnabled,
    });

    return agent;
  }

  const checkAgentInit = (agentId) => agentId === primaryConfig.id || agentConfigs.has(agentId);
  const { edgeMap, agentsToProcess, collectEdges } = createEdgeCollector(
    checkAgentInit,
    skippedAgentIds,
  );

  collectEdges(primaryConfig.edges);

  while (agentsToProcess.size > 0) {
    const agentId = agentsToProcess.values().next().value;
    agentsToProcess.delete(agentId);

    try {
      const agent = await processAgent(agentId);
      if (agent?.edges?.length) {
        collectEdges(agent.edges);
      }
    } catch (error) {
      logger.error(
        `[initializeConnectedAgentGraph] Error processing handoff agent ${agentId}:`,
        error,
      );
      skippedAgentIds.add(agentId);
    }
  }

  primaryConfig.edges = filterOrphanedEdges(Array.from(edgeMap.values()), skippedAgentIds);

  return {
    agentConfigs,
    agentToolContexts,
    userMCPAuthMap,
  };
}

module.exports = {
  initializeConnectedAgentGraph,
};
