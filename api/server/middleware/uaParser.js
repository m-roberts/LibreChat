const uap = require('ua-parser-js');
const { ViolationTypes } = require('librechat-data-provider');
const { handleError } = require('@librechat/api');
const { logViolation } = require('../../cache');

/**
 * Middleware to parse User-Agent header and check if it's from a recognized browser.
 * If the User-Agent is not recognized as a browser, logs a violation and sends an error response.
 *
 * @function
 * @async
 * @param {Object} req - Express request object.
 * @param {Object} res - Express response object.
 * @param {Function} next - Express next middleware function.
 * @returns {void} Sends an error response if the User-Agent is not recognized as a browser.
 *
 * @example
 * app.use(uaParser);
 */
const INTERNAL_IPS = ['172.18.0.0/16', '172.17.0.0/16', '127.0.0.1', '::1'];
const isInternalIP = (ip) => {
  if (!ip) return false;
  return INTERNAL_IPS.some(internal => {
    if (internal.includes('/')) {
      const prefix = internal.split('/')[0];
      return ip.startsWith(prefix.substring(0, prefix.lastIndexOf('.') + 1));
    }
    return ip === internal;
  });
};

async function uaParser(req, res, next) {
  const { NON_BROWSER_VIOLATION_SCORE: score = 20 } = process.env;
  
  // Skip UA check for internal Docker IPs (service-to-service calls)
  const clientIP = req.headers['x-forwarded-for'] || req.ip || '';
  if (isInternalIP(clientIP)) {
    return next();
  }
  
  const ua = uap(req.headers['user-agent']);

  if (!ua.browser.name) {
    const type = ViolationTypes.NON_BROWSER;
    await logViolation(req, res, type, { type }, score);
    return handleError(res, { message: 'Illegal request' });
  }
  next();
}

module.exports = uaParser;
