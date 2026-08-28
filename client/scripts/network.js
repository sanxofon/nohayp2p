window.URL = window.URL || window.webkitURL;
window.isRtcSupported = !!(window.RTCPeerConnection || window.mozRTCPeerConnection || window.webkitRTCPeerConnection);

class ServerConnection {

    constructor() {
        this._connect();
        Events.on('beforeunload', e => this._disconnect());
        Events.on('pagehide', e => this._disconnect());
        document.addEventListener('visibilitychange', e => this._onVisibilityChange());
    }

    _connect() {
        clearTimeout(this._reconnectTimer);
        if (this._isConnected() || this._isConnecting()) return;
        const ws = new WebSocket(this._endpoint());
        ws.binaryType = 'arraybuffer';
        ws.onopen = e => console.log('WS: server connected');
        ws.onmessage = e => this._onMessage(e.data);
        ws.onclose = e => this._onDisconnect();
        ws.onerror = e => console.error(e);
        this._socket = ws;
    }

    _onMessage(msg) {
        msg = JSON.parse(msg);
        console.log('WS:', msg);
        switch (msg.type) {
            case 'peers':
                Events.fire('peers', msg.peers);
                break;
            case 'peer-joined':
                Events.fire('peer-joined', msg.peer);
                break;
            case 'peer-left':
                Events.fire('peer-left', msg.peerId);
                break;
            case 'signal':
                Events.fire('signal', msg);
                break;
            case 'ping':
                this.send({ type: 'pong' });
                break;
            case 'display-name':
                // The serverless backend issues the peer id in-band (no
                // cookie); persist it to resume the identity on reconnect.
                if (msg.message.peerId) {
                    localStorage.setItem('nohayp2p-peerid', msg.message.peerId);
                }
                Events.fire('display-name', msg);
                break;
            default:
                console.error('WS: unkown message type', msg);
        }
    }

    send(message) {
        if (!this._isConnected()) return;
        this._socket.send(JSON.stringify(message));
    }

    _endpoint() {
        const webrtc = window.isRtcSupported ? '/webrtc' : '/fallback';
        let url;
        if (window.NOHAYP2P_WS_URL) {
            // configurable backend, e.g. the serverless Cloudflare Worker
            url = window.NOHAYP2P_WS_URL.replace(/\/+$/, '') + webrtc;
        } else {
            // hack to detect if deployment or development environment
            const protocol = location.protocol.startsWith('https') ? 'wss' : 'ws';
            url = protocol + '://' + location.host + location.pathname + 'server' + webrtc;
        }
        const params = [];
        // resume the server-issued peer id if we have one
        const peerId = localStorage.getItem('nohayp2p-peerid');
        if (peerId) params.push('peerId=' + encodeURIComponent(peerId));
        // a #room= code in the URL joins a named room (works across networks)
        const room = location.hash.match(/room=([a-z0-9-]{6,64})/i);
        if (room) params.push('room=' + encodeURIComponent(room[1].toLowerCase()));
        if (params.length) url += '?' + params.join('&');
        return url;
    }

    _disconnect() {
        this.send({ type: 'disconnect' });
        this._socket.onclose = null;
        this._socket.close();
    }

    _onDisconnect() {
        console.log('WS: server disconnected');
        Events.fire('notify-user', 'Connection lost. Retry in 5 seconds...');
        clearTimeout(this._reconnectTimer);
        this._reconnectTimer = setTimeout(_ => this._connect(), 5000);
    }

    _onVisibilityChange() {
        if (document.hidden) return;
        this._connect();
    }

    _isConnected() {
        return this._socket && this._socket.readyState === this._socket.OPEN;
    }

    _isConnecting() {
        return this._socket && this._socket.readyState === this._socket.CONNECTING;
    }
}

class Peer {

    constructor(serverConnection, peerId) {
        this._server = serverConnection;
        this._peerId = peerId;
        this._filesQueue = [];
        this._busy = false;
        this._chunker = null;
        this._transferMeta = null;
        this._pendingChunks = null;
    }

    sendJSON(message) {
        this._send(JSON.stringify(message));
    }

    sendFiles(files) {
        for (let i = 0; i < files.length; i++) {
            this._filesQueue.push(files[i]);
        }
        if (this._busy) return;
        this._dequeueFile();
    }

    _dequeueFile() {
        if (!this._filesQueue.length) return;
        this._busy = true;
        const file = this._filesQueue.shift();
        this._sendFile(file);
    }

    _sendFile(file) {
        this._transferMeta = { name: file.name, mime: file.type, size: file.size };
        this.sendJSON({
            type: 'header',
            name: file.name,
            mime: file.type,
            size: file.size
        });
        this._chunker = new FileChunker(file,
            chunk => this._send(chunk),
            offset => this._onPartitionEnd(offset));
        this._chunker.nextPartition();
    }

    _onPartitionEnd(offset) {
        this.sendJSON({ type: 'partition', offset: offset });
    }

    _onReceivedPartitionEnd(offset) {
        this.sendJSON({ type: 'partition-received', offset: offset });
    }

    _sendNextPartition() {
        if (!this._chunker || this._chunker.isFileEnd()) return;
        this._chunker.nextPartition();
    }

    _sendProgress(progress) {
        this.sendJSON({ type: 'progress', progress: progress });
    }

    _onMessage(message) {
        if (typeof message !== 'string') {
            this._onChunkReceived(message);
            return;
        }
        message = JSON.parse(message);
        console.log('RTC:', message);
        switch (message.type) {
            case 'header':
                this._onFileHeader(message);
                break;
            case 'partition':
                this._onReceivedPartitionEnd(message);
                break;
            case 'partition-received':
                this._sendNextPartition();
                break;
            case 'progress':
                this._onDownloadProgress(message.progress);
                break;
            case 'transfer-complete':
                this._onTransferCompleted();
                break;
            case 'text':
                this._onTextReceived(message);
                break;
            case 'resume':
                this._onResumeRequest(message);
                break;
            case 'resume-info':
                this._onResumeInfo(message);
                break;
        }
    }

    async _onFileHeader(header) {
        this._lastProgress = 0;
        // chunks may arrive before the async digester creation resolves
        this._pendingChunks = [];
        if (this._digester && this._digester._writable) {
            await this._digester._writeQueue;
            await this._digester._writable.close();
        }
        this._digester = await FileDigester.create({
            name: header.name,
            mime: header.mime,
            size: header.size
        }, file => this._onFileReceived(file), this._peerId);
        const pending = this._pendingChunks;
        this._pendingChunks = null;
        pending.forEach(chunk => this._onChunkReceived(chunk));
    }

    _onChunkReceived(chunk) {
        if(!chunk.byteLength) return;
        if (this._pendingChunks) {
            this._pendingChunks.push(chunk);
            return;
        }
        this._digester.unchunk(chunk);
        const progress = this._digester.progress;
        this._onDownloadProgress(progress);

        // occasionally notify sender about our progress 
        if (progress - this._lastProgress < 0.01) return;
        this._lastProgress = progress;
        this._sendProgress(progress);
    }

    _onDownloadProgress(progress) {
        Events.fire('file-progress', { sender: this._peerId, progress: progress });
    }

    _onFileReceived(proxyFile) {
        Events.fire('file-received', proxyFile);
        this.sendJSON({ type: 'transfer-complete' });
    }

    _onTransferCompleted() {
        this._onDownloadProgress(1);
        this._reader = null;
        this._chunker = null;
        this._transferMeta = null;
        this._busy = false;
        this._dequeueFile();
        Events.fire('notify-user', 'File transfer completed.');
    }

    // Sender asks (after a channel reopen) how much of the current file the
    // receiver already has, so the transfer can resume instead of restarting.
    async _onResumeRequest(message) {
        const meta = { name: message.name, mime: message.mime, size: message.size };
        let offset = 0;
        if (this._digester && !this._digester._writable
            && this._digester._name === meta.name && this._digester._size === meta.size) {
            // in-memory digester from the still-open session: drop the incomplete partition
            offset = Math.floor(this._digester._bytesReceived / PARTITION_SIZE) * PARTITION_SIZE;
            this._digester._buffer.length = offset / 64000;
            this._digester._bytesReceived = offset;
            this._digester.progress = meta.size ? offset / meta.size : 0;
        } else {
            if (this._digester && this._digester._writable) {
                // flush and close the previous OPFS writer before reopening it
                await this._digester._writeQueue;
                await this._digester._writable.close();
                this._digester._writable = null;
            }
            const resumed = await FileDigester.resume(meta, file => this._onFileReceived(file), this._peerId);
            this._digester = resumed.digester;
            offset = resumed.offset;
        }
        this._lastProgress = 0;
        this._pendingChunks = null; // stragglers from the old channel are duplicates of the dropped tail
        this.sendJSON({ type: 'resume-info', offset: offset });
        if (offset > 0) this._sendProgress(offset / meta.size);
        if (offset >= meta.size && meta.size > 0) {
            // already complete on disk: finalize and confirm without receiving more
            this._digester._writeQueue.then(() => this._digester._finalize());
        }
    }

    // Receiver answered a resume request: seek the chunker and keep sending.
    _onResumeInfo(message) {
        if (!this._chunker || !this._transferMeta) return;
        const offset = message.offset || 0;
        if (offset >= this._transferMeta.size) return; // receiver has it all; it will finalize and confirm
        if (offset > 0) this._onDownloadProgress(offset / this._transferMeta.size);
        this._chunker.seekTo(offset);
        this._chunker.nextPartition();
    }

    sendText(text) {
        const unescaped = btoa(unescape(encodeURIComponent(text)));
        this.sendJSON({ type: 'text', text: unescaped });
    }

    _onTextReceived(message) {
        const escaped = decodeURIComponent(escape(atob(message.text)));
        Events.fire('text-received', { text: escaped, sender: this._peerId });
    }
}

class RTCPeer extends Peer {

    constructor(serverConnection, peerId) {
        super(serverConnection, peerId);
        if (!peerId) return; // we will listen for a caller
        this._connect(peerId, true);
    }

    _connect(peerId, isCaller) {
        if (!this._conn) this._openConnection(peerId, isCaller);

        if (isCaller) {
            this._openChannel();
        } else {
            this._conn.ondatachannel = e => this._onChannelOpened(e);
        }
    }

    _openConnection(peerId, isCaller) {
        this._isCaller = isCaller;
        this._peerId = peerId;
        this._conn = new RTCPeerConnection(RTCPeer.config);
        this._conn.onicecandidate = e => this._onIceCandidate(e);
        this._conn.onconnectionstatechange = e => this._onConnectionStateChange(e);
        this._conn.oniceconnectionstatechange = e => this._onIceConnectionStateChange(e);
    }

    _openChannel() {
        const channel = this._conn.createDataChannel('data-channel', { 
            ordered: true,
            reliable: true // Obsolete. See https://developer.mozilla.org/en-US/docs/Web/API/RTCDataChannel/reliable
        });
        channel.onopen = e => this._onChannelOpened(e);
        this._conn.createOffer().then(d => this._onDescription(d)).catch(e => this._onError(e));
    }

    _onDescription(description) {
        // description.sdp = description.sdp.replace('b=AS:30', 'b=AS:1638400');
        this._conn.setLocalDescription(description)
            .then(_ => this._sendSignal({ sdp: description }))
            .catch(e => this._onError(e));
    }

    _onIceCandidate(event) {
        if (!event.candidate) return;
        this._sendSignal({ ice: event.candidate });
    }

    onServerMessage(message) {
        if (!this._conn) this._connect(message.sender, false);

        if (message.sdp) {
            this._conn.setRemoteDescription(new RTCSessionDescription(message.sdp))
                .then( _ => {
                    if (message.sdp.type === 'offer') {
                        return this._conn.createAnswer()
                            .then(d => this._onDescription(d));
                    }
                })
                .catch(e => this._onError(e));
        } else if (message.ice) {
            this._conn.addIceCandidate(new RTCIceCandidate(message.ice));
        }
    }

    _onChannelOpened(event) {
        console.log('RTC: channel opened with', this._peerId);
        const channel = event.channel || event.target;
        channel.binaryType = 'arraybuffer';
        channel.onmessage = e => this._onMessage(e.data);
        channel.onclose = e => this._onChannelClosed();
        this._channel = channel;
        if (this._busy && this._chunker && this._transferMeta) {
            // channel reopened mid-transfer: ask the receiver how much it
            // already has instead of restarting from scratch
            this.sendJSON({ type: 'resume',
                name: this._transferMeta.name,
                mime: this._transferMeta.mime,
                size: this._transferMeta.size
            });
        }
    }

    _onChannelClosed() {
        console.log('RTC: channel closed', this._peerId);
        if (this._chunker) this._chunker.abort();
        if (!this._isCaller) return;
        this._connect(this._peerId, true); // reopen the channel
    }

    _onConnectionStateChange(e) {
        console.log('RTC: state changed:', this._conn.connectionState);
        switch (this._conn.connectionState) {
            case 'disconnected':
                this._onChannelClosed();
                break;
            case 'failed':
                this._conn = null;
                this._onChannelClosed();
                break;
        }
    }

    _onIceConnectionStateChange() {
        switch (this._conn.iceConnectionState) {
            case 'failed':
                console.error('ICE Gathering failed');
                break;
            default:
                console.log('ICE Gathering', this._conn.iceConnectionState);
        }
    }

    _onError(error) {
        console.error(error);
    }

    _send(message) {
        if (!this._channel || this._channel.readyState !== 'open') return this.refresh();
        this._channel.send(message);
    }

    _sendSignal(signal) {
        signal.type = 'signal';
        signal.to = this._peerId;
        this._server.send(signal);
    }

    refresh() {
        // check if channel is open. otherwise create one
        if (this._isConnected() || this._isConnecting()) return;
        this._connect(this._peerId, this._isCaller);
    }

    _isConnected() {
        return this._channel && this._channel.readyState === 'open';
    }

    _isConnecting() {
        return this._channel && this._channel.readyState === 'connecting';
    }
}

class PeersManager {

    constructor(serverConnection) {
        this.peers = {};
        this._server = serverConnection;
        Events.on('signal', e => this._onMessage(e.detail));
        Events.on('peers', e => this._onPeers(e.detail));
        Events.on('files-selected', e => this._onFilesSelected(e.detail));
        Events.on('send-text', e => this._onSendText(e.detail));
        Events.on('peer-left', e => this._onPeerLeft(e.detail));
    }

    _onMessage(message) {
        if (!this.peers[message.sender]) {
            this.peers[message.sender] = new RTCPeer(this._server);
        }
        this.peers[message.sender].onServerMessage(message);
    }

    _onPeers(peers) {
        peers.forEach(peer => {
            if (this.peers[peer.id]) {
                this.peers[peer.id].refresh();
                return;
            }
            if (window.isRtcSupported && peer.rtcSupported) {
                this.peers[peer.id] = new RTCPeer(this._server, peer.id);
            } else {
                this.peers[peer.id] = new WSPeer(this._server, peer.id);
            }
        })
    }

    sendTo(peerId, message) {
        this.peers[peerId].send(message);
    }

    _onFilesSelected(message) {
        this.peers[message.to].sendFiles(message.files);
    }

    _onSendText(message) {
        this.peers[message.to].sendText(message.text);
    }

    _onPeerLeft(peerId) {
        const peer = this.peers[peerId];
        delete this.peers[peerId];
        if (!peer || !peer._peer) return;
        peer._peer.close();
    }

}

class WSPeer {
    _send(message) {
        message.to = this._peerId;
        this._server.send(message);
    }
}

// Partition size as actually produced by FileChunker (16 chunks of 64 KB).
// Resume offsets are aligned to this boundary so sender and receiver agree
// on chunk order.
const PARTITION_SIZE = Math.ceil(1e6 / 64000) * 64000;

class FileChunker {

    constructor(file, onChunk, onPartitionEnd) {
        this._chunkSize = 64000; // 64 KB
        this._maxPartitionSize = 1e6; // 1 MB
        this._offset = 0;
        this._partitionSize = 0;
        this._file = file;
        this._onChunk = onChunk;
        this._onPartitionEnd = onPartitionEnd;
        this._reader = new FileReader();
        this._reader.addEventListener('load', e => this._onChunkRead(e.target.result));
        this._aborted = false;
    }

    seekTo(offset) {
        this._offset = offset;
        this._partitionSize = 0;
        this._aborted = false;
    }

    abort() {
        this._aborted = true;
    }

    nextPartition() {
        this._partitionSize = 0;
        this._readChunk();
    }

    _readChunk() {
        const chunk = this._file.slice(this._offset, this._offset + this._chunkSize);
        this._reader.readAsArrayBuffer(chunk);
    }

    _onChunkRead(chunk) {
        if (this._aborted) return;
        this._offset += chunk.byteLength;
        this._partitionSize += chunk.byteLength;
        this._onChunk(chunk);
        if (this.isFileEnd()) return;
        if (this._isPartitionEnd()) {
            this._onPartitionEnd(this._offset);
            return;
        }
        this._readChunk();
    }

    repeatPartition() {
        this._offset -= this._partitionSize;
        this._nextPartition();
    }

    _isPartitionEnd() {
        return this._partitionSize >= this._maxPartitionSize;
    }

    isFileEnd() {
        return this._offset >= this._file.size;
    }

    get progress() {
        return this._offset / this._file.size;
    }
}

class FileDigester {

    constructor(meta, callback) {
        this._buffer = [];
        this._bytesReceived = 0;
        this._size = meta.size;
        this._mime = meta.mime || 'application/octet-stream';
        this._name = meta.name;
        this._callback = callback;
        this._writable = null;    // OPFS writable stream, when available
        this._fileHandle = null;
        this._writeQueue = Promise.resolve();
        this.progress = 0;
    }

    // Stores the incoming file in OPFS (origin private file system) so a
    // partial download survives a page reload. Falls back to an in-memory
    // buffer when OPFS is unavailable (older browsers).
    static async create(meta, callback, peerId) {
        const digester = new FileDigester(meta, callback);
        if (!FileDigester._opfsSupported()) return digester;
        try {
            const dir = await navigator.storage.getDirectory();
            // overwrites any stale partial file from a previous attempt
            digester._fileHandle = await dir.getFileHandle(FileDigester._key(meta, peerId), { create: true });
            digester._writable = await digester._fileHandle.createWritable();
        } catch (e) {
            console.warn('FileDigester: OPFS unavailable, receiving in memory', e);
        }
        return digester;
    }

    // Resumes a previous partial download from OPFS. Returns { digester, offset }
    // with offset aligned down to a partition boundary (the incomplete tail is
    // dropped, the sender re-sends it).
    static async resume(meta, callback, peerId) {
        const digester = new FileDigester(meta, callback);
        let offset = 0;
        if (FileDigester._opfsSupported()) {
            try {
                const dir = await navigator.storage.getDirectory();
                digester._fileHandle = await dir.getFileHandle(FileDigester._key(meta, peerId), { create: true });
                const file = await digester._fileHandle.getFile();
                offset = Math.floor(file.size / PARTITION_SIZE) * PARTITION_SIZE;
                digester._writable = await digester._fileHandle.createWritable({ keepExistingData: true });
                if (file.size > offset) await digester._writable.truncate(offset);
                digester._bytesReceived = offset;
                digester.progress = digester._size ? offset / digester._size : 0;
            } catch (e) {
                console.warn('FileDigester: OPFS unavailable, receiving in memory', e);
            }
        }
        return { digester: digester, offset: offset };
    }

    unchunk(chunk) {
        if (this._writable) {
            this._writeQueue = this._writeQueue.then(() => this._writable.write(chunk));
        } else {
            this._buffer.push(chunk);
        }
        this._bytesReceived += chunk.byteLength || chunk.size;
        this.progress = this._bytesReceived / this._size;
        if (isNaN(this.progress)) this.progress = 1

        if (this._bytesReceived < this._size) return;
        // we are done: flush pending writes, then finalize
        this._writeQueue = this._writeQueue.then(() => this._finalize());
    }

    async _finalize() {
        let blob;
        if (this._writable) {
            await this._writable.close();
            this._writable = null;
            // keep the .part file: the returned File references it on disk
            blob = await this._fileHandle.getFile();
        } else {
            blob = new Blob(this._buffer, { type: this._mime });
            this._buffer = null; // Allow GC of the received buffer
        }
        this._callback({
            name: this._name,
            mime: this._mime,
            size: this._size,
            blob: blob
        });
    }

    static _key(meta, peerId) {
        return 'nohayp2p-' + hashCodeString(peerId + '|' + meta.name + '|' + meta.size) + '.part';
    }

    static _opfsSupported() {
        return !!(navigator.storage && navigator.storage.getDirectory);
    }

    // Deletes partial downloads older than 24 h. Called once per page load.
    static cleanup() {
        if (FileDigester._cleanedUp) return;
        FileDigester._cleanedUp = true;
        if (!FileDigester._opfsSupported()) return;
        (async () => {
            try {
                const dir = await navigator.storage.getDirectory();
                const dayAgo = Date.now() - 24 * 60 * 60 * 1000;
                for await (const [name, handle] of dir.entries()) {
                    if (!name.startsWith('nohayp2p-') || !name.endsWith('.part')) continue;
                    try {
                        const file = await handle.getFile();
                        if (file.lastModified < dayAgo) await dir.removeEntry(name);
                    } catch (e) { /* ignore individual entries */ }
                }
            } catch (e) { /* entries() unsupported (old Safari) etc. */ }
        })();
    }

}

// Java-style hashCode, used to derive short OPFS file names
function hashCodeString(str) {
    let hash = 0;
    for (let i = 0; i < str.length; i++) {
        hash = ((hash << 5) - hash) + str.charCodeAt(i);
        hash |= 0;
    }
    return Math.abs(hash).toString(36);
}

class Events {
    static fire(type, detail) {
        window.dispatchEvent(new CustomEvent(type, { detail: detail }));
    }

    static on(type, callback) {
        return window.addEventListener(type, callback, false);
    }

    static off(type, callback) {
        return window.removeEventListener(type, callback, false);
    }
}


RTCPeer.config = {
    'sdpSemantics': 'unified-plan',
    'iceServers': [{
        urls: 'stun:stun.l.google.com:19302'
    }]
}

// delete partial downloads older than 24 h (fire and forget)
FileDigester.cleanup();
