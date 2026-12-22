#include <QApplication>
#include <QLabel>
#include <QPushButton>
#include <QScreen>
#include <QTimer>
#include <QVBoxLayout>
#include <QWidget>
#include <QWindow>
#include <iostream>

int main(int argc, char** argv)
{
    QApplication application(argc, argv);
    QWidget window;
    window.setWindowTitle("Industrial Gateway - M0 WSLg Probe");
    auto* layout = new QVBoxLayout(&window);
    layout->addWidget(new QLabel("M0: Qt Widgets on WSLg"));
    layout->addWidget(new QLabel(QString("Qt %1 | platform: %2").arg(qVersion(), QGuiApplication::platformName())));
    layout->addWidget(new QLabel("Environment probe only. Gateway features are not implemented."));
    auto* close = new QPushButton("Close probe");
    layout->addWidget(close);
    QObject::connect(close, &QPushButton::clicked, &window, &QWidget::close);
    window.resize(600, 220);
    window.show();
    window.raise();
    window.activateWindow();
    std::cout << "Qt=" << qVersion() << " platform=" << QGuiApplication::platformName().toStdString()
              << " window_shown=true (requires actual visual observation)" << std::endl;
    QTimer capture_timer;
    int attempts = 0;
    if (argc == 3 && QString::fromLocal8Bit(argv[1]) == "--capture") {
        // Capture the exposed native X11 window, never an offscreen widget render.
        const QString destination = QString::fromLocal8Bit(argv[2]);
        QObject::connect(&capture_timer, &QTimer::timeout, [&, destination]() {
            ++attempts;
            if (window.windowHandle() && window.windowHandle()->isExposed()) {
                const auto image = window.screen()->grabWindow(window.winId());
                if (!image.isNull()) {
                    const auto pixels = image.toImage();
                    const auto first = pixels.pixel(0, 0);
                    bool varied = false;
                    for (int y = 0; y < pixels.height() && !varied; ++y) {
                        for (int x = 0; x < pixels.width(); ++x) {
                            if (pixels.pixel(x, y) != first) { varied = true; break; }
                        }
                    }
                    if (!varied) {
                        std::cerr << "Native capture returned a uniform image; invalid visual evidence" << std::endl;
                        application.exit(1);
                        return;
                    }
                }
                if (!image.isNull() && image.save(destination, "PNG")) {
                    std::cout << "native_window_exposed=true capture_saved=" << destination.toStdString() << std::endl;
                    application.exit(0);
                    return;
                }
            }
            if (attempts >= 20) {
                std::cerr << "Native window capture failed" << std::endl;
                application.exit(1);
            }
        });
        capture_timer.start(500);
    }
    const int result = application.exec();
    std::cout << "Qt event loop exit=" << result << std::endl;
    return result;
}
