#pragma once

#include <QCoreApplication>
#include <QLibrary>

#include <iostream>

namespace gateway {

inline int cleanup_font_cache()
{
    static bool called = false;
    if (called) {
        std::cerr << "字体缓存清理失败：FcFini 已调用，不能重复清理\n";
        return 1;
    }

    if (QCoreApplication::instance() != nullptr) {
        std::cerr << "字体缓存清理失败：QApplication 尚未销毁\n";
        return 1;
    }

    QLibrary fontconfig(QStringLiteral("libfontconfig.so.1"));
    if (!fontconfig.load()) {
        std::cerr << "字体缓存清理失败：无法加载 libfontconfig.so.1："
                  << fontconfig.errorString().toStdString() << '\n';
        return 1;
    }

    using FcFiniFunction = void (*)();
    const auto fini = reinterpret_cast<FcFiniFunction>(fontconfig.resolve("FcFini"));
    if (fini == nullptr) {
        std::cerr << "字体缓存清理失败：无法解析 FcFini："
                  << fontconfig.errorString().toStdString() << '\n';
        return 1;
    }

    called = true;
    fini();
    return 0;
}

} // namespace gateway
