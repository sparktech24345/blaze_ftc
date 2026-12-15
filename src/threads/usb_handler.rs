use crate::serialization::packet::{Packet, Packets, FRAME_BYTES, MAX_PACKET_LEN, MIN_PACKET_LEN};
use crate::telemetry::telemetry::{get_class_loader, load_class};
use crate::{BLAZEFTC_CLASS, JAVA_VM, RUNNING};
use core::slice;
use crossbeam_channel::{unbounded, Receiver, RecvTimeoutError, Sender};
use jni::objects::{JByteArray, JByteBuffer, JClass};
use jni::refs::Global;
use jni::sys::{jbyte, jint, jsize};
use jni::{jni_sig, jni_str, AttachConfig, AttachGuard, Env, JValue, ScopeToken};
use log::log;
use std::error::Error;
use std::io::{Read, Write};
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::task::ready;
use std::thread;
use std::time::Duration;
use spin_sleep::sleep;

pub fn start_usb_write_thread() -> Sender<Packets> {
    let (tx, rx) = unbounded();
    thread::spawn(move || {
        let Some(vm) = JAVA_VM.get() else {
            log::error!("USB write worker started before Java VM initialization");
            usb_link_lost();
            return;
        };
        let res = vm.attach_current_thread(move |env: &mut Env| -> Result<(), jni::errors::Error> {
            let rx = rx;
            let Some(object) = BLAZEFTC_CLASS.get().map(Global::as_obj) else {
                log::error!("USB write worker started before BlazeFTC initialization");
                usb_link_lost();
                return Ok(());
            };
            let class_loader = get_class_loader(env, object);
            let blazeftc_class = load_class(env, &class_loader, "dev.anygeneric.blazeftc.BlazeFTC");
            let mut failures = UsbFailures::default();
            while RUNNING.load(Ordering::SeqCst) {
                let packets = match rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(packets) => packets,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => {
                        log::error!("USB write queue disconnected");
                        usb_link_lost();
                        break;
                    }
                };
                match do_write_thread(env, &blazeftc_class, packets) {
                    Ok(()) => failures.succeeded(),
                    Err(error) => {
                        //this batch is lost. the usb link only carries the expansion hub: the robot loop's next tick
                        //resends its motor enables and powers and servo enables and positions
                        if let Some(hub) = crate::HUB_1.get() {
                            hub.mark_outputs_lost();
                        }
                        failures.failed(env, "write", &error);
                        //while the link is down the robot keeps queueing writes. never replay those stale commands
                        //once it's back: drop them, the resend from mark_outputs_lost carries the current values
                        let mut dropped = 0usize;
                        while rx.try_recv().is_ok() {
                            dropped += 1;
                        }
                        if dropped > 0 {
                            log::trace!("dropped {} stale usb write batches", dropped);
                        }
                    }
                }
            }
            Ok(())
        });
        match res {
            Ok(()) => log::info!("USB Write Thread Dead"),
            Err(error) => {
                log::error!("USB write worker failed: {}", error);
                usb_link_lost();
            }
        }
    });
    tx
}
///this usb link only carries the expansion hub. whatever happens to it must never touch the global RUNNING flag:
///that would also stop the control hub (its uart link is fine) and with it the whole teleop
fn usb_link_lost() {
    log::error!("expansion hub usb link lost; the control hub keeps working");
}
///a usb read/write can fail for a moment (esd, a loose cable, an expansion hub brownout). retry quickly at first,
///then slower, but never give up: if the hub comes back, so does its data
const FAST_RETRIES: u32 = 50;
const FAST_RETRY_DELAY: Duration = Duration::from_millis(20);
const SLOW_RETRY_DELAY: Duration = Duration::from_millis(250);
#[derive(Default)]
struct UsbFailures {
    consecutive: u32,
}
impl UsbFailures {
    fn succeeded(&mut self) {
        if self.consecutive > 0 {
            log::info!("USB link recovered after {} failed attempts", self.consecutive);
        }
        self.consecutive = 0;
    }
    ///clears the pending java exception (any later jni call on this thread would fail otherwise) and waits
    fn failed(&mut self, env: &mut Env, what: &str, error: &jni::errors::Error) {
        let describe = self.consecutive < 5 || self.consecutive % 100 == 0;
        if env.exception_check() {
            if describe {
                env.exception_describe();
            }
            env.exception_clear();
        }
        self.consecutive += 1;
        if describe {
            log::error!("USB {} failed ({} times in a row): {}", what, self.consecutive, error);
        }
        thread::sleep(if self.consecutive < FAST_RETRIES { FAST_RETRY_DELAY } else { SLOW_RETRY_DELAY });
    }
}
fn do_write_thread(env: &mut Env, class: &JClass, packets: Packets) -> Result<(), jni::errors::Error> {
    let bytes = Packet::conv_byte_vec(packets);
    log::trace!("usb writing packets as {} bytes", bytes.len());
    let arr = env.byte_array_from_slice(&bytes)?;
    //    public static void writeToUsb(byte[] b, int bytes)
    let result = env.call_static_method(class,
                                        jni_str!("writeToUsb"),
                                        jni_sig!("([B)V"),
                                        &[JValue::Object(&arr)]);
    //this thread never pops its jni frame, so the array must be freed even when the call failed
    env.delete_local_ref(arr);
    result.map(|_| ())
}
pub fn start_usb_read_thread() -> Receiver<Packet> {
    let (tx, rx) = unbounded();
    thread::spawn(move || {
        let Some(vm) = JAVA_VM.get() else {
            log::error!("USB read worker started before Java VM initialization");
            usb_link_lost();
            return;
        };
        let res = vm.attach_current_thread(move |env: &mut Env| -> Result<(), jni::errors::Error> {
            log::info!("usb read thread started...");
            let tx = tx;
            let Some(object) = BLAZEFTC_CLASS.get().map(Global::as_obj) else {
                log::error!("USB read worker started before BlazeFTC initialization");
                usb_link_lost();
                return Ok(());
            };
            let class_loader = get_class_loader(env, object);
            let blazeftc_class = load_class(env, &class_loader, "dev.anygeneric.blazeftc.BlazeFTC");
            const LEN: usize = 1024;
            let mut bytes = [0u8; LEN];
            let bytes_buffer = env.new_byte_array(LEN)?;
            let mut assume_locked = false;
            let mut failures = UsbFailures::default();
            log::info!("usb read thread entering loop...");
            while RUNNING.load(Ordering::SeqCst) {
                match do_read_thread(env, &blazeftc_class, &mut bytes, &bytes_buffer, &mut assume_locked) {
                    Ok(None) => {log::info!("usb read thread derailed!!!"); assume_locked = false;}
                    Ok(Some(it)) => {
                        failures.succeeded();
                        //the uart read thread does this for the control hub (attention flags, see LynxHub::note_attention)
                        if let Some(hub) = crate::HUB_1.get() {
                            hub.notify_receive_packet(&it);
                        }
                        if tx.send(it).is_err() {
                            log::error!("USB read queue disconnected");
                            usb_link_lost();
                            break;
                        }
                    }
                    Err(error) => {
                        //we may have stopped mid-packet, so find the next frame start again
                        assume_locked = false;
                        failures.failed(env, "read", &error);
                    }
                }
            }
            Ok(())
        });
        match res {
            Ok(()) => log::info!("USB Read Thread Dead"),
            Err(error) => {
                log::error!("USB read worker failed: {}", error);
                usb_link_lost();
            }
        }
    });
    rx
}
fn do_read_thread(env: &mut Env, blazeftc: &JClass, vec: &mut [u8], bytes: &JByteArray, assume_lock: &mut bool) -> Result<Option<Packet>, jni::errors::Error> {
    let mut pos = 0;
    if !*assume_lock {
        while pos <= 1 {
            while pos == 0 {
                do_read(env, blazeftc, vec, bytes, 0, 1)?;
                if vec[pos] == FRAME_BYTES[0] {
                    log::info!("usb read good byte 1: {}", vec[0]);
                    pos = 1;
                } else {
                    log::info!("usb read bad byte 1: {}", vec[0]);
                }
            }
            do_read(env, blazeftc, vec, bytes, 1, 1)?;
            if vec[pos] == FRAME_BYTES[1] {
                pos = 2;
            } else {
                log::info!("usb read bad byte 2: {}", vec[1]);
                pos = 0;//reset if bad
            }
        }
        log::info!("usb read good bytes locked");
        *assume_lock = true;
    }
    //either the next two bytes (the length, a u16), or all four if we were already locked
    do_read(env, blazeftc, vec, bytes, pos, 4 - pos)?;
    let packet_len = u16::from_le_bytes(vec[2..4].try_into().expect("could not convert bytes type")) as usize;
    if packet_len < MIN_PACKET_LEN || packet_len > MAX_PACKET_LEN.min(vec.len()) {
        //corrupted length: packet_len - 4 would underflow, or we'd read past the buffer. resync instead
        log::info!("usb read impossible packet length {}", packet_len);
        return Ok(None);
    }
    do_read(env, blazeftc, vec, bytes, 4, packet_len - 4)?;
    let pack = Packet::from_data(&vec[0..packet_len]);
    log::trace!("USB READ PACKET!!! {:?}", pack);
    Ok(pack)
}
fn do_read(env: &mut Env, blaze: &JClass, vec: &mut [u8], bytes: &JByteArray, pos: usize, len: usize) -> Result<(), jni::errors::Error> {
    env.call_static_method(blaze,
                           jni_str!("readFromUsbExact"),
                           jni_sig!("([BII)V"),
                           &[JValue::Object(bytes), JValue::Int(pos as jint), JValue::Int(len as jint)])?;
    //copy straight into our buffer: this runs several times per packet, so no temporary allocation
    bytes.get_region(env, pos as jsize, bytemuck::cast_slice_mut::<u8, jbyte>(&mut vec[pos..pos + len]))?;
    log::trace!("just read from usb bytes: {:?}", &vec[pos..pos + len]);
    Ok(())
}