#!/usr/bin/env python3
# Headless LoRa RX for LimeSDR Mini (gr-lora_sdr) → ZMQ JSON
# - Emits rich header JSON on every acquired frame (even if payload CRC fails)
# - Emits payload JSON when a valid length/CRC path is present
# - Robust ZMQ (publisher is a plain zeromq.pub_msg_sink)
# - Extra debug: prints crc_verif message ports, shows stream tags, fallback AnyMsg publisher

from __future__ import annotations
import argparse, time, json, binascii

from gnuradio import gr, zeromq, blocks, pdu
import osmosdr
import pmt

# Try both import paths for the OOT
try:
    from gnuradio import lora_sdr
except Exception:
    import lora_sdr  # type: ignore


# ------------ JSON helper blocks ------------

class PduToJson(gr.basic_block):
    """Convert decoded payload PDUs (meta + u8vector) to JSON."""
    def __init__(self, protocol: str = "meshtastic", ch_name: str = "chan"):
        gr.basic_block.__init__(self, name="pdu_to_json", in_sig=None, out_sig=None)
        self.protocol, self.ch_name = protocol, ch_name
        self.message_port_register_in(pmt.intern("pdu_in"))
        self.message_port_register_out(pmt.intern("json_out"))
        self.set_msg_handler(pmt.intern("pdu_in"), self._handle)

    def _handle(self, msg):
        if not pmt.is_pair(msg):
            return
        meta, vec = pmt.car(msg), pmt.cdr(msg)
        try:
            b = bytes(bytearray(pmt.u8vector_elements(vec)))
        except Exception:
            b = b""
        # Try to pull a DevAddr-like field if it looks like LoRaWAN (bytes 1..4)
        addr = None
        if len(b) >= 5:
            try:
                addr = binascii.hexlify(b[1:5]).decode().upper()
            except Exception:
                addr = None

        out = {
            "protocol": self.protocol,
            "event": "lora_payload",
            "time": time.time(),
            "ch": self.ch_name,
            "addr": addr or "unknown",
        }
        if pmt.is_dict(meta):
            k = pmt.intern("rssi")
            if pmt.dict_has_key(meta, k):
                try:
                    out["rssi"] = float(pmt.to_double(pmt.dict_ref(meta, k, pmt.from_double(0))))
                except Exception:
                    pass
        self.message_port_pub(pmt.intern("json_out"), pmt.intern(json.dumps(out)))


class FrameInfoToJson(gr.basic_block):
    """Convert header_decoder frame_info (PMT dict) into rich JSON."""
    def __init__(self, protocol: str = "meshtastic", ch_name: str = "chan"):
        gr.basic_block.__init__(self, name="frame_info_to_json", in_sig=None, out_sig=None)
        self.protocol, self.ch_name = protocol, ch_name
        self.message_port_register_in(pmt.intern("in"))
        self.message_port_register_out(pmt.intern("json_out"))
        self.set_msg_handler(pmt.intern("in"), self._handle)

    @staticmethod
    def _pmt_to_dict(d):
        out = {}
        if not pmt.is_dict(d):
            return out
        try:
            keys = pmt.dict_keys(d)
            n = pmt.length(keys)
        except Exception:
            return out
        for i in range(n):
            k = pmt.nth(i, keys)
            key = pmt.symbol_to_string(k)
            val = pmt.dict_ref(d, k, pmt.PMT_NIL)
            try:
                if pmt.is_integer(val):
                    out[key] = int(pmt.to_long(val))
                elif pmt.is_real(val):
                    out[key] = float(pmt.to_double(val))
                elif pmt.is_bool(val):
                    out[key] = bool(pmt.to_bool(val))
                elif pmt.is_symbol(val):
                    out[key] = pmt.symbol_to_string(val)
                else:
                    out[key] = str(val)
            except Exception:
                out[key] = str(val)
        return out

    def _handle(self, msg):
        info = self._pmt_to_dict(msg)
        out = {
            "protocol": self.protocol,
            "event": "lora_header",
            "time": time.time(),
            "ch": self.ch_name,
        }
        # Promote common header fields if present
        for k_src in ("payload_len", "has_crc", "cr", "sf", "bw", "rssi", "snr", "cfo"):
            if k_src in info:
                out[k_src] = info[k_src]
        out["header"] = info
        self.message_port_pub(pmt.intern("json_out"), pmt.intern(json.dumps(out)))


class AnyMsgToJson(gr.basic_block):
    """Best-effort converter from any PMT message to JSON (debug fallback)."""
    def __init__(self, ch_name: str = "chan"):
        gr.basic_block.__init__(self, name="anymsg_to_json", in_sig=None, out_sig=None)
        self.ch_name = ch_name
        self.message_port_register_in(pmt.intern("in"))
        self.message_port_register_out(pmt.intern("json_out"))
        self.set_msg_handler(pmt.intern("in"), self._handle)

    def _handle(self, msg):
        try:
            if pmt.is_pair(msg):
                meta, vec = pmt.car(msg), pmt.cdr(msg)
                try:
                    b = bytes(bytearray(pmt.u8vector_elements(vec)))
                    body = {"bytes_b64": binascii.b2a_base64(b, newline=False).decode()}
                except Exception:
                    body = {"vec": str(vec)}
                meta_d = {}
                if pmt.is_dict(meta):
                    keys = pmt.dict_keys(meta)
                    for i in range(pmt.length(keys)):
                        k = pmt.nth(i, keys)
                        meta_d[pmt.symbol_to_string(k)] = str(pmt.dict_ref(meta, k, pmt.PMT_NIL))
                out = {"event":"lora_payload_any","ch":self.ch_name,"time":time.time(),
                       "meta":meta_d, "body":body}
            else:
                out = {"event":"lora_payload_any","ch":self.ch_name,"time":time.time(),
                       "msg": str(msg)}
        except Exception as e:
            out = {"event":"lora_payload_any","ch":self.ch_name,"time":time.time(),
                   "error": repr(e)}
        self.message_port_pub(pmt.intern("json_out"), pmt.intern(json.dumps(out)))


# ------------ Top block ------------

class top_block(gr.top_block):
    def __init__(self, args):
        gr.top_block.__init__(self, "lora_pub_lime_headless")

        # Osmocom source (LimeSDR Mini via Soapy)
        dev_args = f"driver=lime,antenna={args.antenna}"
        self.src = osmosdr.source(args=dev_args)
        self.src.set_sample_rate(args.samp_rate)
        self.src.set_center_freq(args.center_freq)
        self.src.set_gain(args.gain)
        if args.rf_bw:
            try: self.src.set_bandwidth(args.rf_bw)
            except Exception: pass
        try: self.src.set_min_output_buffer(16384)
        except Exception: pass

        # LoRa RX chain (stream domain)
        soft = True
        impl_head = False
        pay_len = 11
        has_crc = True
        cr = args.cr
        sf = args.sf
        bw = int(args.lora_bw)
        osr = max(1, int(args.samp_rate / bw))

        self.frame_sync = lora_sdr.frame_sync(
            int(args.center_freq), bw, sf, impl_head,
            [int(args.sync)],   # sync word list
            osr,
            int(args.preamble)
        )
        self.fft_demod   = lora_sdr.fft_demod(soft, True)
        self.gray_map    = lora_sdr.gray_mapping(soft)
        self.deintl      = lora_sdr.deinterleaver(soft)
        self.hamming_dec = lora_sdr.hamming_dec(soft)
        self.hdr_dec     = lora_sdr.header_decoder(impl_head, cr, pay_len, has_crc, False, True)
        self.dewhite     = lora_sdr.dewhitening()
        self.crc_verif   = lora_sdr.crc_verif(1, False)

        # Debug visibility: list message out ports + capture tags
        try:
            names = [pmt.symbol_to_string(p) for p in self.crc_verif.message_ports_out()]
            print("[info] crc_verif message OUT ports:", (", ".join(names) or "(none)"))
        except Exception:
            pass
        try:
            self.tag_dbg = blocks.tag_debug(1, "crc_out", "")
            self.tag_dbg.set_display(True)
            self.connect(self.crc_verif, self.tag_dbg)
        except Exception:
            pass

        # JSON publishers & ZMQ
        self.pdu2json    = PduToJson(protocol="meshtastic", ch_name=args.chan_name)
        self.header2json = FrameInfoToJson(protocol="meshtastic", ch_name=args.chan_name)
        self.anymsg2json = AnyMsgToJson(ch_name=args.chan_name)
        self.pub         = zeromq.pub_msg_sink(address=args.pub, timeout=0, bind=True)

        # Stream wiring
        self.connect(self.src,         self.frame_sync)
        self.connect(self.frame_sync,  self.fft_demod)
        self.connect(self.fft_demod,   self.gray_map)
        self.connect(self.gray_map,    self.deintl)
        self.connect(self.deintl,      self.hamming_dec)
        self.connect(self.hamming_dec, self.hdr_dec)
        self.connect(self.hdr_dec,     self.dewhite)
        self.connect(self.dewhite,     self.crc_verif)

        # Header path → JSON → PUB (always)
        self.msg_connect((self.hdr_dec, "frame_info"), (self.header2json, "in"))
        self.msg_connect((self.header2json, "json_out"), (self.pub, "in"))

        # Payload path: tagged stream → PDU (try many tag keys), else message ports, else AnyMsg
        try:
            out_size = int(self.crc_verif.output_signature().sizeof_stream_item(0))
        except Exception:
            out_size = 1

        connected = False
        for key in ("packet_len","payload_len","frame_len",
                    "lora_len","lora_payload_len","length","len","nbytes"):
            try:
                ts2pdu = pdu.tagged_stream_to_pdu(out_size, key)
                self.connect(self.crc_verif, ts2pdu)
                self.msg_connect((ts2pdu, 'pdus'), (self.pdu2json, 'pdu_in'))
                print(f"[info] hooked tagged_stream_to_pdu with key='{key}'")
                connected = True
                break
            except Exception:
                try: self.disconnect(self.crc_verif, ts2pdu)
                except Exception: pass
                continue

        # Fallback: connect any message output ports
        try:
            outs = self.crc_verif.message_ports_out()
            names = [pmt.symbol_to_string(p) for p in outs]
        except Exception:
            names = []
        for name in names:
            # Try PDU first (if the port is actually 'pdus')
            if not connected:
                try:
                    self.msg_connect((self.crc_verif, name), (self.pdu2json, 'pdu_in'))
                    print(f"[info] hooked message port '{name}' → pdu2json")
                    connected = True
                except Exception:
                    pass
            # Always tee to AnyMsg for visibility
            try:
                self.msg_connect((self.crc_verif, name), (self.anymsg2json, 'in'))
                print(f"[info] hooked message port '{name}' → anymsg2json")
            except Exception:
                pass

        # Publish payload JSON (from either PDU or AnyMsg)
        self.msg_connect((self.pdu2json,    "json_out"), (self.pub, "in"))
        self.msg_connect((self.anymsg2json, "json_out"), (self.pub, "in"))


# ------------ CLI ------------

def main():
    ap = argparse.ArgumentParser()
    # RF front-end
    ap.add_argument("--center-freq", type=float, default=906.875e6)
    ap.add_argument("--samp-rate",   type=float, default=5e5)     # 500 ksps (SF11/BW250k friendly)
    ap.add_argument("--gain",        type=float, default=45.0)
    ap.add_argument("--rf-bw",       type=float, default=0.0, help="optional RF front-end bandwidth")
    ap.add_argument("--antenna",     type=str,   default="LNAW")

    # LoRa PHY
    ap.add_argument("--sf",          type=int,   default=11)
    ap.add_argument("--cr",          type=int,   default=1)       # 1≈4/5, 4≈4/8
    ap.add_argument("--lora-bw",     type=float, default=250e3)
    ap.add_argument("--sync",        type=lambda x:int(x,0), default=0x2B)
    ap.add_argument("--preamble",    type=int,   default=16)

    # Publisher
    ap.add_argument("--pub",         type=str,   default="tcp://*:5561")
    ap.add_argument("--chan-name",   type=str,   default="MESH-US915-906.875")

    args = ap.parse_args()

    tb = top_block(args)
    tb.start()
    try:
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        pass
    tb.stop(); tb.wait()


if __name__ == "__main__":
    main()

