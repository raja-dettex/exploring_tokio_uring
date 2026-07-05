

use tokio::{net::unix::SocketAddr, task::AbortHandle};
use tokio_uring::{buf::{BoundedBufMut, IoBuf, IoBufMut}, net::{TcpListener, TcpStream}};
use tokio_util::sync::CancellationToken;

fn main() {
    tracing_subscriber::fmt()
        .with_thread_ids(true)
        .with_thread_names(true).init();
    let cancellation_token = CancellationToken::new();
    let token_clone = cancellation_token.clone();
    let _ = std::thread::spawn(move || { 
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(4)
            .build()
            .unwrap()
            .block_on(async_main(token_clone));
    });
    let token_clone_2 = cancellation_token.clone();
    ctrlc::set_handler(move || { 
        tracing::info!("cancellation  signal received, requesting cancellation");
        cancellation_token.cancel();
    }).expect("Error setting Ctrl-C handler");
    
    tokio_uring::start(start_server(token_clone_2));
    
}


async fn async_main(cancellation_token: CancellationToken) { 
    tracing::info!("starting another runtime handle");
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(3));
    loop { 
        tokio::select! {
            _ = interval.tick() => { 
                tokio::spawn(async move { 
                    tracing::info!("spawning other tasks");
                    tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
                    tracing::info!("first task ")
                });
                tokio::spawn(async move { 
                    tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
                    tracing::info!("second task ")
                });    
            },
            _ = cancellation_token.cancelled() => { 
                tracing::info!("cancellation requested, aborting all tasks from async main");
                break;
            }
        };
    }    
}

async fn start_server(cancellation_token: CancellationToken) { 
    let listener = TcpListener::bind("0.0.0.0:8080".parse().expect("abc")).expect("used port");   
    let mut abort_handles = Vec::new();
    loop { 
        tokio::select! {
            _ = cancellation_token.cancelled() => {
                tracing::info!("cancellation is requsted, aborting all handles");
                abort_handles.iter().for_each(|handle: &AbortHandle| handle.abort() );  
                break;
            },
            it = listener.accept() => { 
                let (stream, _) = it.unwrap();
                let handle = tokio_uring::spawn(handle_connection(stream));
                abort_handles.push(handle.abort_handle());
            }
        }
    }
}



async fn handle_connection(stream: TcpStream) { 
    tracing::info!("handling tcp connection");
    //let buf_mut = 
    let mut read_buf = vec![0u8; 10];
    let mut total = 0;
    loop { 
        let (num_bytes_read_res, buf_read) = stream.read(read_buf).await;
        read_buf = buf_read;
        match num_bytes_read_res {
            Ok(read_bytes) => { 
                if read_bytes == 0 { 
                    break;
                }
                total += read_bytes;
            }
            Err(err) => tracing::info!("error reading bytes {err:?}")
        }
    }
    tracing::info!("read {} bytes from the connection", total);
}