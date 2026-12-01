'use strict';

const NATIVE_APP_ID = 'omniposnative';

function isControlled(appId, appDef) {
    return appId === NATIVE_APP_ID || !!(appDef && appDef.group === 'companion' && appDef.companionId);
}

function isAllowed(appId, appDef, nativeState, companionState) {
    if (appId === NATIVE_APP_ID) {
        return !!(nativeState && nativeState.omniposnative === true);
    }
    if (appDef && appDef.group === 'companion' && appDef.companionId) {
        const globalState = companionState && companionState.global;
        return !!(globalState && globalState[appDef.companionId] === true);
    }
    return true;
}

module.exports = { isControlled, isAllowed };
