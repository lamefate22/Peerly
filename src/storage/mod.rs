//! Подсистема дискового хранения: блочная запись `.peerly_part`, `.peerly_meta`, манифесты папок и BLAKE3-хэширование.

pub mod chunker;
pub mod hasher;
pub mod manifest;
pub mod resolver;
pub mod resume;
