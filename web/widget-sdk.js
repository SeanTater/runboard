/*
 * Runboard widget SDK — loaded inside sandboxed custom-widget iframes.
 *
 * Gives a widget access to its panel data and a small set of audited
 * host calls over postMessage. The iframe cannot reach the parent DOM,
 * cookies, or the network; everything flows through this bridge.
 *
 *   RunPanel.onUpdate(data => { ... })     initial + every panel update
 *   RunPanel.host.log(message)
 *   RunPanel.host.copyText(text)
 *   RunPanel.host.openUrl(url)             http/https only, opens in parent
 */
(function () {
  'use strict';

  var pending = {};
  var seq = 0;
  var updateHandlers = [];
  var lastData = undefined;

  function send(msg) {
    msg.source = 'runboard-widget';
    parent.postMessage(msg, '*');
  }

  function hostCall(method, args) {
    return new Promise(function (resolve, reject) {
      var id = 'c' + ++seq;
      pending[id] = { resolve: resolve, reject: reject };
      send({ type: 'host-call', callId: id, method: method, args: args });
      setTimeout(function () {
        if (pending[id]) {
          delete pending[id];
          reject(new Error('host call timed out: ' + method));
        }
      }, 10000);
    });
  }

  function emitUpdate(data) {
    lastData = data;
    for (var i = 0; i < updateHandlers.length; i++) {
      try { updateHandlers[i](data); } catch (e) { console.error('RunPanel update handler:', e); }
    }
  }

  window.RunPanel = {
    get data() { return lastData; },
    onUpdate: function (cb) {
      updateHandlers.push(cb);
      if (lastData !== undefined) {
        try { cb(lastData); } catch (e) { console.error(e); }
      }
    },
    host: {
      log: function (message) { return hostCall('log', { message: String(message) }); },
      copyText: function (text) { return hostCall('copyText', { text: String(text) }); },
      openUrl: function (url) { return hostCall('openUrl', { url: String(url) }); }
    }
  };

  window.addEventListener('message', function (e) {
    var d = e.data;
    if (!d || d.source !== 'runboard') return;
    if (d.type === 'init' || d.type === 'update') {
      emitUpdate(d.panel ? d.panel.data : d.data);
    } else if (d.type === 'host-result') {
      var p = pending[d.callId];
      if (p) {
        delete pending[d.callId];
        if (d.ok) p.resolve(d.value);
        else p.reject(new Error(d.error || 'host call failed'));
      }
    }
  });

  send({ type: 'ready' });
})();