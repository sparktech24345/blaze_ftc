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
use crate::threads::diagnostics;

pub fn start_usb_write_thread() -> Sender<Packets> {
    let (tx, rx) = unbounded();
    thread::spawn(move || {
        let Some(vm) = JAVA_VM.get() else {
            log::error!("USB write worker started before Java VM initialization");
            crate::stop_after_transport_failure();
            return;
        };
        let res = vm.attach_current_thread(move |env: &mut Env| -> Result<(), jni::errors::Error> {
            let rx = rx;
            let Some(object) = BLAZEFTC_CLASS.get().map(Global::as_obj) else {
                log::error!("USB write worker started before BlazeFTC initialization");
                crate::stop_after_transport_failure();
                return Ok(());
            };
            let class_loader = get_class_loader(env, object);
            let blazeftc_class = load_class(env, &class_loader, "dev.anygeneric.blazeftc.BlazeFTC");
            while RUNNING.load(Ordering::SeqCst) {
                let packets = match rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(packets) => packets,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => {
                        log::error!("USB write queue disconnected");
                        crate::stop_after_transport_failure();
                        break;
                    }
                };
                if let Err(error) = do_write_thread(env, &blazeftc_class, packets) {
                    log::error!("USB write failed: {}", error);
                    crate::stop_after_transport_failure();
                    break;
                }
            }
            Ok(())
        });
        match res {
            Ok(()) => log::info!("USB Write Thread Dead"),
            Err(error) => {
                log::error!("USB write worker failed: {}", error);
                crate::stop_after_transport_failure();
            }
        }
    });
    tx
}
fn do_write_thread(env: &mut Env, class: &JClass, packets: Packets) -> Result<(), jni::errors::Error> {
    let write_summary = diagnostics::summarize_packet_write(&packets);
    let bytes = Packet::conv_byte_vec(packets);
    log::trace!("usb writing packets as {} bytes", bytes.len());
    diagnostics::usb_write_started(bytes.len());
    let arr = env.byte_array_from_slice(&bytes)?;
    //    public static void writeToUsb(byte[] b, int bytes)
    env.call_static_method(class,
                                        jni_str!("writeToUsb"),
                                        jni_sig!("([B)V"),
                                        &[JValue::Object(&arr)])
        ?;
    diagnostics::usb_write_finished(write_summary);
    env.delete_local_ref(arr);
    Ok(())
}
pub fn start_usb_read_thread() -> Receiver<Packet> {
    diagnostics::start();
    let (tx, rx) = unbounded();
    thread::spawn(move || {
        let Some(vm) = JAVA_VM.get() else {
            log::error!("USB read worker started before Java VM initialization");
            crate::stop_after_transport_failure();
            return;
        };
        let res = vm.attach_current_thread(move |env: &mut Env| -> Result<(), jni::errors::Error> {
            log::info!("usb read thread started...");
            let tx = tx;
            let Some(object) = BLAZEFTC_CLASS.get().map(Global::as_obj) else {
                log::error!("USB read worker started before BlazeFTC initialization");
                crate::stop_after_transport_failure();
                return Ok(());
            };
            let class_loader = get_class_loader(env, object);
            let blazeftc_class = load_class(env, &class_loader, "dev.anygeneric.blazeftc.BlazeFTC");
            const LEN: usize = 1024;
            let mut bytes = [0u8; LEN];
            let bytes_buffer = env.new_byte_array(LEN)?;
            let mut assume_locked = false;
            log::info!("usb read thread entering loop...");
            while RUNNING.load(Ordering::SeqCst) {
                match do_read_thread(env, &blazeftc_class, &mut bytes, &bytes_buffer, &mut assume_locked) {
                    Ok(None) => {log::info!("usb read thread derailed!!!"); assume_locked = false;}
                    Ok(Some(it)) => {
                        diagnostics::usb_packet_received(&it);
                        if tx.send(it).is_err() {
                            log::error!("USB read queue disconnected");
                            crate::stop_after_transport_failure();
                            break;
                        }
                    }
                    Err(error) => {
                        log::error!("USB read failed: {}", error);
                        crate::stop_after_transport_failure();
                        break;
                    }
                }
            }
            Ok(())
        });
        match res {
            Ok(()) => log::info!("USB Read Thread Dead"),
            Err(error) => {
                log::error!("USB read worker failed: {}", error);
                crate::stop_after_transport_failure();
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
    diagnostics::usb_read_started(pos, len);
    env.call_static_method(blaze,
                           jni_str!("readFromUsbExact"),
                           jni_sig!("([BII)V"),
                           &[JValue::Object(bytes), JValue::Int(pos as jint), JValue::Int(len as jint)])?;
    let mut jb = vec![0 as jbyte; len];
    bytes.get_region(env, pos as jsize, &mut jb)?;
    for i in 0..len {
        vec[pos + i] = jb[i] as u8
    }
    diagnostics::usb_read_finished();
    log::trace!("just read from usb bytes: {:?}", &vec[pos..pos + len]);
    Ok(())
}