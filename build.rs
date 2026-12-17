//! Сборочный скрипт Peerly: встраивает иконку приложения в бинарник Windows.
#![forbid(unsafe_code)]

fn main() {
    println!("cargo:rerun-if-changed=assets/icons/peerly.ico");
    println!("cargo:rerun-if-changed=assets/icons/peerly.rc");

    #[cfg(target_os = "windows")]
    if let Err(err) =
        embed_resource::compile("assets/icons/peerly.rc", embed_resource::NONE).manifest_optional()
    {
        println!("cargo:warning=Не удалось встроить иконку приложения в Windows-ресурсы: {err}");
    }
}
