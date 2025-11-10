#!/usr/bin/env python3
# Meshtastic LoRa detector/capture for LimeSDR Mini (GNU Radio 3.10 + gr-lora_sdr)
# - Header JSON + payload JSON (FULL on success; PARTIAL on timeout)
# - CFO comb via IQ rotator (e.g. -6/-3/0/+3/+6 kHz)
# - Byte delay after dewhitening so framer can grab bytes
# - OPTIONAL per-branch AGC
# - Single shared ZMQ PUB socket (bind once per process)

from __future__ import annotations
import argparse, time, json, threading, sys, binascii, math
import numpy as np
from gnuradio import gr, blocks, pdu, analog
import osmosdr
import pmt

try:
    from gnuradio import lora_sdr
except Exception:
    import lora_sdr  # type: ignore

try:
    import zmq
except Exception:
    zmq = None


def _pmt_dict_to_py(d) -> dict:
    out = {}
    if not pmt.is_dict(d): return out
    keys = pmt.dict_keys(d); n = pmt.length(keys)
    for i in range(n):
        k = pmt.nth(i, keys)
        key = pmt.symbol_to_string(k)
        val = pmt.dict_ref(d, k, pmt.PMT_NIL)
        try:
            if pmt.is_integer(val): out[key] = int(pmt.to_long(val))
            elif pmt.is_real(val): out[key] = float(pmt.to_double(val))
            elif pmt.is_bool(val): out[key] = bool(pmt.to_bool(val))
            elif pmt.is_symbol(val): out[key] = pmt.symbol_to_string(val)
            else: out[key] = str(val)
        except Exception:
            out[key] = str(val)
    return out


class HeaderToJsonSink(gr.basic_block):
    def __init__(self, ch_name: str, pub_socket, sf_default: int, bw_default: int, verbose: bool):
        gr.basic_block.__init__(self, name="header_to_json", in_sig=None, out_sig=None)
        self.ch, self.sf_default, self.bw_default, self.verbose = ch_name, sf_default, bw_default, verbose
        self.message_port_register_in(pmt.intern("in"))
        self.set_msg_handler(pmt.intern("in"), self._handle)
        self.pub = pub_socket  # shared PUB socket (may be None)

    def _emit(self, obj: dict):
        line = json.dumps(obj, separators=(",", ":"), ensure_ascii=False)
        print(line, flush=True)
        if self.pub is not None:
            try: self.pub.send_string(line)
            except Exception: pass

    def _handle(self, msg):
        info = _pmt_dict_to_py(msg)
        payload_len = info.get("payload_len", info.get("pay_len"))
        has_crc     = info.get("has_crc",     info.get("crc"))
        sf = info.get("sf", self.sf_default)
        bw = info.get("bw", self.bw_default)
        cr = info.get("cr")
        out = {
            "protocol":"meshtastic","event":"lora_header","time":time.time(),"ch":self.ch,
            "payload_len":payload_len,"has_crc":has_crc,"cr":cr,"sf":sf,"bw":bw,
            "rssi":info.get("rssi"),"snr":info.get("snr"),"cfo":info.get("cfo"),
            "header":info
        }
        if self.verbose:
            print(f"[hdr] len={payload_len} sf={sf} bw={bw} cr={cr} [{self.ch}]", file=sys.stderr)
        self._emit(out)


class PduToJsonSink(gr.basic_block):
    def __init__(self, ch_name: str, pub_socket, label: str, verbose: bool):
        gr.basic_block.__init__(self, name=f"pdu_to_json_{label}", in_sig=None, out_sig=None)
        self.ch, self.label, self.verbose = ch_name, label, verbose
        self.message_port_register_in(pmt.intern("in"))
        self.set_msg_handler(pmt.intern("in"), self._handle)
        self.pub = pub_socket  # shared PUB socket (may be None)

    def _emit(self, obj: dict):
        line = json.dumps(obj, separators=(",", ":"), ensure_ascii=False)
        print(line, flush=True)
        if self.pub is not None:
            try: self.pub.send_string(line)
            except Exception: pass

    def _handle(self, msg):
        if not pmt.is_pair(msg): return
        meta, vec = pmt.car(msg), pmt.cdr(msg)
        try: b = bytes(bytearray(pmt.u8vector_elements(vec)))
        except Exception: b = b""
        meta_d = _pmt_dict_to_py(meta) if pmt.is_dict(meta) else {}
        out = {
            "protocol":"meshtastic","event":"lora_payload_raw","src":self.label,"time":time.time(),
            "ch":self.ch,"payload_len":len(b),"payload_b64":binascii.b2a_base64(b, newline=False).decode(),
            "meta":meta_d
        }
        if self.verbose: print(f"[pdu:{self.label}] {len(b)} bytes [{self.ch}]", file=sys.stderr)
        self._emit(out)


class HeaderGuidedFramer(gr.basic_block):
    """Stream-in (u8) + header message-in → emits one PDU with up to N bytes."""
    def __init__(self, ring_bytes: int = 16384, verbose: bool = False, max_timeout_s: float = 1.8):
        gr.basic_block.__init__(self, name="header_guided_framer", in_sig=[np.uint8], out_sig=None)
        self.message_port_register_in(pmt.intern("frame_info"))
        self.set_msg_handler(pmt.intern("frame_info"), self._on_header)
        self.message_port_register_out(pmt.intern("pdus"))
        self._need = 0; self._buf = bytearray(); self._meta = {}
        self._ring = bytearray(); self._ring_max = int(max(512, ring_bytes))
        self._deadline = 0.0; self._verbose = verbose; self._max_timeout = float(max_timeout_s)

    @staticmethod
    def _toa_seconds(sf: int, bw: int, cr_idx: int, pay_len: int, crc_present: int = 1,
                     preamble: int = 16, ih: int = 0, ldro: int = 0) -> float:
        Ts = (2.0 ** sf) / float(bw)
        DE = 1 if ldro or (sf >= 11 and bw <= 125000) else 0
        CRp = (cr_idx + 4)
        num = (8 * pay_len - 4 * sf + 28 + 16 * (1 if crc_present else 0) - 20 * ih)
        den = (4 * (sf - 2 * DE))
        payloadSymb = 8 + max(int(np.ceil(num / den)) * CRp, 0)
        preamble_time = (preamble + 4.25) * Ts
        return preamble_time + payloadSymb * Ts

    def _on_header(self, msg):
        info = _pmt_dict_to_py(msg)
        n = info.get("payload_len", info.get("pay_len"))
        try: n = int(n or 0)
        except Exception: n = 0
        if n <= 0: return
        self._need = n; self._buf.clear()
        if self._ring:
            take = min(len(self._ring), n)
            if take > 0: self._buf.extend(self._ring[-take:])
        keep = ("payload_len","pay_len","has_crc","crc","cr","sf","bw","rssi","snr","cfo","ldro_mode")
        self._meta = {k: info.get(k) for k in keep if k in info}
        if "payload_len" not in self._meta and "pay_len" in self._meta:
            self._meta["payload_len"] = self._meta["pay_len"]

        sf  = int(self._meta.get("sf", 11))
        bw  = int(self._meta.get("bw", 250000))
        cri = int(self._meta.get("cr", 1))
        crc = int(self._meta.get("has_crc", self._meta.get("crc", 1)) or 0)
        ldro= int(self._meta.get("ldro_mode", 0) or 0)

        toa = self._toa_seconds(sf, bw, cri, n, crc_present=crc, ldro=ldro)
        timeout = min(self._max_timeout, toa + 0.25); self._deadline = time.time() + timeout

        if self._verbose:
            print(f"[framer] armed {n}B (seed={len(self._buf)}), ToA≈{toa*1000:.0f}ms, timeout={timeout*1000:.0f}ms",
                  file=sys.stderr)

    def general_work(self, input_items, output_items):
        data = input_items[0]; n_in = len(data)
        if n_in:
            self._ring.extend(bytes(data))
            if len(self._ring) > self._ring_max: del self._ring[:-self._ring_max]
        if self._need > 0:
            room = self._need - len(self._buf)
            if room > 0 and n_in > 0:
                take = min(n_in, room); self._buf.extend(bytes(data[:take])); self.consume(0, take); n_in -= take
                if self._verbose: print(f"[framer] captured {len(self._buf)}/{self._need} bytes", file=sys.stderr)
            if len(self._buf) >= self._need:
                meta = pmt.to_pmt(self._meta); vec = pmt.init_u8vector(len(self._buf), self._buf)
                self.message_port_pub(pmt.intern("pdus"), pmt.cons(meta, vec))
                if self._verbose: print(f"[framer] emitted FULL {len(self._buf)} bytes", file=sys.stderr)
                self._need = 0; self._buf.clear()
                if n_in > 0: self.consume(0, n_in)
                return 0
            if self._deadline and time.time() > self._deadline and len(self._buf) > 0:
                meta = pmt.to_pmt(dict(self._meta, partial=True, expected_len=self._need))
                vec  = pmt.init_u8vector(len(self._buf), self._buf)
                self.message_port_pub(pmt.intern("pdus"), pmt.cons(meta, vec))
                if self._verbose:
                    print(f"[framer] emitted PARTIAL {len(self._buf)}/{self._need} bytes (timeout)", file=sys.stderr)
                self._need = 0; self._buf.clear()
                if n_in > 0: self.consume(0, n_in)
                return 0
        if n_in > 0: self.consume(0, n_in)
        return 0


class RetuneThread(threading.Thread):
    def __init__(self, tb: gr.top_block, src, freqs, dwell_s=4.0, settle_ms=100):
        super().__init__(daemon=True); self.tb, self.src = tb, src
        self.freqs = [float(f) for f in freqs]; self.dwell = max(0.2, float(dwell_s))
        self.settle = max(0, int(settle_ms)) / 1000.0; self._run = True
    def stop(self): self._run = False
    def run(self):
        i = 0
        while self._run and self.freqs:
            f = self.freqs[i % len(self.freqs)]; i += 1
            try: self.tb.lock(); self.src.set_center_freq(f); self.tb.unlock()
            finally:
                if self.settle: time.sleep(self.settle)
            time.sleep(self.dwell)


class LoraBranch:
    """One CFO-offset branch (optional AGC → rotator → LoRa RX chain)."""
    def __init__(self, tb: gr.top_block, a, eff_center_hz: float, offset_hz: float,
                 shared_src, header_label: str):
        self.tb = tb
        self.offset_hz = float(offset_hz)
        self.ch_name = f"{header_label}@{self.offset_hz:+.0f}Hz"

        # Pre chain: optional AGC then rotator
        self.rot = blocks.rotator_cc(2.0 * math.pi * self.offset_hz / a.samp_rate)
        if a.agc:
            self.agc = analog.agc_cc(1e-2, 1e-3, 1.0, 1.0); self.agc.set_max_gain(65536)
        else:
            self.agc = None

        soft = True; impl_head = False; pay_len = a.pay_len; has_crc = True
        sf = a.sf; bw = int(a.lora_bw); osr = max(1, int(a.samp_rate / bw))

        # Only rotator applies offset; frame_sync uses device center (avoid double CFO)
        self.frame_sync = lora_sdr.frame_sync(int(eff_center_hz), bw, sf, impl_head, [int(a.sync)], osr, 8)
        self.fft_demod   = lora_sdr.fft_demod(soft, True)
        self.gray_map    = lora_sdr.gray_mapping(soft)
        self.deintl      = lora_sdr.deinterleaver(soft)
        self.hamming_dec = lora_sdr.hamming_dec(soft)
        self.hdr_dec     = lora_sdr.header_decoder(impl_head, a.cr, pay_len, has_crc, False, True)
        self.dewhite     = lora_sdr.dewhitening()
        self.byte_delay  = blocks.delay(gr.sizeof_char, a.byte_delay)
        self.crc_verif   = lora_sdr.crc_verif(1, False)

        self.null_sink   = blocks.null_sink(1)
        self.framer      = HeaderGuidedFramer(ring_bytes=a.ring, verbose=a.verbose, max_timeout_s=a.max_timeout)

        # Sinks (per-branch labels), use shared PUB socket
        pub = tb.pub_socket
        self.header_out  = HeaderToJsonSink(self.ch_name, pub, a.sf, int(a.lora_bw), a.verbose)
        self.pdu_out_hdr = PduToJsonSink(self.ch_name, pub, f"framer{self.offset_hz:+.0f}", a.verbose)
        self.pdu_out_ts  = PduToJsonSink(self.ch_name, pub, f"tagged{self.offset_hz:+.0f}", a.verbose)
        self.pdu_out_crc = PduToJsonSink(self.ch_name, pub, f"crcmsg{self.offset_hz:+.0f}", a.verbose)

        # Wiring: src → (agc?) → rot → LoRa chain
        if self.agc is not None:
            tb.connect(shared_src, self.agc); tb.connect(self.agc, self.rot)
        else:
            tb.connect(shared_src, self.rot)

        tb.connect(self.rot,          self.frame_sync)
        tb.connect(self.frame_sync,   self.fft_demod)
        tb.connect(self.fft_demod,    self.gray_map)
        tb.connect(self.gray_map,     self.deintl)
        tb.connect(self.deintl,       self.hamming_dec)
        tb.connect(self.hamming_dec,  self.hdr_dec)
        tb.connect(self.hdr_dec,      self.dewhite)
        tb.connect(self.hdr_dec,      self.null_sink)   # satisfy stream out

        tb.connect(self.dewhite, self.byte_delay)
        tb.connect(self.byte_delay, self.crc_verif)
        tb.connect(self.byte_delay, self.framer)

        if a.verbose:
            try:
                self.tagdbg = blocks.tag_debug(1, f"DEWHITE@{self.offset_hz:+.0f}Hz", "")
                self.tagdbg.set_display(True)
                tb.connect(self.byte_delay, self.tagdbg)
            except Exception:
                pass

        tb.msg_connect((self.hdr_dec, "frame_info"), (self.header_out, "in"))
        tb.msg_connect((self.hdr_dec, "frame_info"), (self.framer,     "frame_info"))
        tb.msg_connect((self.framer,  "pdus"),       (self.pdu_out_hdr,"in"))

        # tagged_stream_to_pdu fallback
        try:
            out_sz = int(self.byte_delay.output_signature().sizeof_stream_item(0))
        except Exception:
            out_sz = 1
        for key in ("packet_len","payload_len","pay_len","lora_len","length","len","nbytes","frame_len","pkt_len"):
            try:
                ts2pdu = pdu.tagged_stream_to_pdu(out_sz, key)
                tb.connect(self.byte_delay, ts2pdu)
                tb.msg_connect((ts2pdu, "pdus"), (self.pdu_out_ts, "in"))
                break
            except Exception:
                continue

        # CRC verifier message PDUs (if present)
        try:
            names = [pmt.symbol_to_string(p) for p in self.crc_verif.message_ports_out()]
            for name in names:
                try: tb.msg_connect((self.crc_verif, name), (self.pdu_out_crc, "in"))
                except Exception: pass
        except Exception:
            pass


class top_block(gr.top_block):
    def __init__(self, a):
        gr.top_block.__init__(self, "meshtastic_detect_cfo_comb")

        eff_center = float(a.center_freq + a.tune_offset)

        # Shared ZMQ PUB (bind once)
        self.pub_socket = None
        if a.pub:
            try:
                if zmq is None:
                    print("[warn] pyzmq not installed; --pub ignored", file=sys.stderr)
                else:
                    ctx = zmq.Context.instance()
                    s = ctx.socket(zmq.PUB)
                    if a.pub.startswith("tcp://*"):
                        s.bind(a.pub); time.sleep(0.1)
                    else:
                        s.connect(a.pub)
                    self.pub_socket = s
            except Exception as e:
                print(f"[warn] ZMQ publish not available: {e}", file=sys.stderr)
                self.pub_socket = None

        # Lime via Soapy (osmosdr)
        dev = f"driver=lime,antenna={a.antenna}"
        self.src = osmosdr.source(args=dev)
        self.src.set_sample_rate(a.samp_rate)
        self.src.set_center_freq(eff_center)
        self.src.set_gain(a.gain)

        try: self.src.set_freq_corr(a.freq_corr)
        except Exception: pass

        if a.rf_bw:
            try: self.src.set_bandwidth(a.rf_bw)
            except Exception: pass

        for fn, arg in (("set_dc_offset_mode", 1), ("set_dc_offset", (0.0+0.0j)), ("set_iq_balance_mode", 0)):
            try: getattr(self.src, fn)(arg)
            except Exception: pass

        try:
            need = int(max(8192, (a.samp_rate / a.lora_bw) * (2**a.sf + 64)))
            self.src.set_min_output_buffer(need + 2048)
        except Exception:
            pass

        self.branches = []
        offsets = [float(x.strip()) for x in a.offsets.split(",")] if a.offsets.strip() else [0.0]
        for off in offsets:
            self.branches.append(
                LoraBranch(self, a, eff_center, off, self.src, a.chan_name)
            )

        self.hopper = None
        if a.freqs:
            freqs = [float(x) for x in a.freqs.split(",") if x.strip()]
            if freqs:
                self.src.set_center_freq(freqs[0])
                self.hopper = RetuneThread(self, self.src, freqs, a.dwell, a.settle_ms)
                self.hopper.start()


def parse_args():
    ap = argparse.ArgumentParser(description="Meshtastic LoRa detect/capture (header + payload) with CFO comb + byte delay")
    # RF
    ap.add_argument("--center-freq", type=float, default=906.875e6)
    ap.add_argument("--tune-offset", type=float, default=0.0)
    ap.add_argument("--freq-corr",   type=float, default=0.0)
    ap.add_argument("--samp-rate",   type=float, default=1e6)
    ap.add_argument("--gain",        type=float, default=40.0)
    ap.add_argument("--rf-bw",       type=float, default=0.0)
    ap.add_argument("--antenna",     type=str,   default="LNAW")
    # PHY
    ap.add_argument("--sf",          type=int,   default=11)
    ap.add_argument("--cr",          type=int,   default=1)
    ap.add_argument("--lora-bw",     type=float, default=250e3)
    ap.add_argument("--sync",        type=lambda x:int(x,0), default=0x2B)
    ap.add_argument("--pay-len",     type=int,   default=11)
    # Output / debug
    ap.add_argument("--chan-name",   type=str,   default="MESH-US915")
    ap.add_argument("--pub",         type=str,   default="tcp://*:5562")  # moved default to 5562
    ap.add_argument("--verbose",     action="store_true")
    ap.add_argument("--ring",        type=int,   default=16384)
    ap.add_argument("--max-timeout", type=float, default=1.8)
    ap.add_argument("--agc",         action="store_true")
    ap.add_argument("--byte-delay",  type=int,   default=96, help="bytes to delay after dewhitening")
    # CFO comb
    ap.add_argument("--offsets",     type=str,   default="0,3000,-3000")
    # Optional small-list hopping
    ap.add_argument("--freqs",       type=str,   default="")
    ap.add_argument("--dwell",       type=float, default=4.0)
    ap.add_argument("--settle-ms",   type=int,   default=100)
    return ap.parse_args()


def main():
    a = parse_args()
    tb = top_block(a)
    tb.start()
    try:
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        pass
    finally:
        try:
            if tb.hopper: tb.hopper.stop(); time.sleep(0.1)
        except Exception:
            pass
        tb.stop(); tb.wait()


if __name__ == "__main__":
    main()

