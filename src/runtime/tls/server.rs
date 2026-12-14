use super::*;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
    service::TowerToHyperService,
};
use tokio::{
    net::TcpListener,
    sync::{watch, Semaphore},
    task::JoinSet,
};

pub(crate) async fn serve(
    listener: TcpListener,
    router: axum::Router,
    tls: Option<Arc<rustls::ServerConfig>>,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let Some(tls) = tls else {
        return axum::serve(listener, router)
            .with_graceful_shutdown(shutdown)
            .await;
    };
    let acceptor = tokio_rustls::TlsAcceptor::from(tls);
    let capacity = Arc::new(Semaphore::new(128));
    let mut tasks = JoinSet::new();
    let mut shutdown = Box::pin(shutdown);
    let (stop, stopped) = watch::channel(false);
    loop {
        tokio::select! {biased;
            _=&mut shutdown=>break,
            Some(result)=tasks.join_next(),if !tasks.is_empty()=>{if let Err(error)=result{log::warn!("TLS HTTP task: {error}");}},
            connection=listener.accept()=>{
                let(socket,_)=connection?;let Ok(permit)=capacity.clone().try_acquire_owned()else{continue;};
                let acceptor=acceptor.clone();let router=router.clone();let mut stopped=stopped.clone();
                tasks.spawn(async move {
                    let _permit=permit;
                    let stream=tokio::select! {biased;
                        _=crate::presence::fenced(&mut stopped)=>return,
                        stream=tokio::time::timeout(Duration::from_secs(5),acceptor.accept(socket))=>match stream {
                            Ok(Ok(stream))=>stream,
                            Ok(Err(error))=>{log::debug!("TLS HTTP handshake rejected: {error}");return;},
                            Err(_)=>return,
                        }
                    };
                    let builder=Builder::new(TokioExecutor::new());
                    let connection=builder.serve_connection_with_upgrades(TokioIo::new(stream),TowerToHyperService::new(router));
                    tokio::pin!(connection);
                    tokio::select! {biased;
                        _=crate::presence::fenced(&mut stopped)=>{connection.as_mut().graceful_shutdown();let _=connection.await;},
                        result=&mut connection=>{if let Err(error)=result{log::debug!("TLS HTTP connection closed: {error}");}},
                    }
                });
            }
        }
    }
    stop.send_replace(true);
    let drain = async { while tasks.join_next().await.is_some() {} };
    if tokio::time::timeout(Duration::from_secs(30), drain)
        .await
        .is_err()
    {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
    Ok(())
}
